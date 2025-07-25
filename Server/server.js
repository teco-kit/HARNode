const express = require('express');
const bodyParser = require('body-parser');
const fs = require('fs');
const path = require('path');
const http = require('http');
const dgram = require('dgram'); // Add UDP support
const socketIo = require('socket.io');
const multer = require('multer'); // For handling file uploads
const archiver = require('archiver'); // Added for zipping downloads
const { time } = require('console');

const app = express();
const httpServer = http.createServer(app);
const io = socketIo(httpServer);
const udpServer = dgram.createSocket('udp4');
const ntpServer = dgram.createSocket('udp4');

// Add tracking for device ID 1 sampling rate
let device1ReadingsCount = 0;
let device1LastChecked = Date.now();

const dataDir = path.join(__dirname, 'data');
if (!fs.existsSync(dataDir)) {
  fs.mkdirSync(dataDir, { recursive: true });
}

// Assumes the base dataset directory and the 'videos' subdirectory
// are created when the recording starts (/api/start-recording).
const storage = multer.diskStorage({
  destination: function (req, file, cb) {
    // Validate that fileName exists in the request body
    if (!req.body || !req.body.fileName) {
      return cb(new Error('Missing fileName parameter in request'), null);
    }
    
    // Construct the path to the videos directory
    const datasetDir = path.join(dataDir, req.body.fileName);
    const videoDir = path.join(datasetDir, 'videos');

    // Create the directory if it doesn't exist
    try {
      fs.mkdirSync(videoDir, { recursive: true });
      cb(null, videoDir);
    } catch (err) {
      console.error(`Error creating video directory: ${err.message}`);
      cb(err);
    }
  },
  filename: function (req, file, cb) {
    // Add timestamp to prevent filename collisions
    const timestamp = Date.now();
    const filename = `${timestamp}_${file.originalname}`;
    cb(null, filename);
  }
});

// Middleware - ensure body-parser runs before multer routes needing req.body
app.use(bodyParser.json({ limit: '50mb' })); // For parsing application/json
app.use(bodyParser.urlencoded({ extended: true, limit: '50mb' })); // For parsing application/x-www-form-urlencoded (often used by forms)


app.use(express.static(path.join(__dirname, 'public')));

// Disable CSP for this project
app.use((req, res, next) => {
  res.removeHeader('Content-Security-Policy');
  res.setHeader('Content-Security-Policy', "default-src * 'unsafe-inline' 'unsafe-eval'; script-src * 'unsafe-inline' 'unsafe-eval'; connect-src * 'unsafe-inline'; img-src * data: blob: 'unsafe-inline'; frame-src *; style-src * 'unsafe-inline';");
  next();
});

let isRecording = false;
let recordingStartTime = null;
let connectedDevices = new Map();
let recordingFileName = '';
let READINGS_PER_PACKET = 30;

function createCsvHeader() {
  return 'timestamp,device_id,ax,ay,az,gx,gy,gz,mx,my,mz\n';
}

function startRecording(datasetName = null) {
  isRecording = true;
  recordingStartTime = Date.now();

  // Use provided dataset name or generate a default one
  // Ensure filename is filesystem-safe
  const safeDatasetName = datasetName ? datasetName.replace(/[^a-z0-9_\-]/gi, '_') : 'recording';
  recordingFileName = `${safeDatasetName}_${new Date().toISOString().replace(/:/g, '-').replace(/\..+/, '')}`;

  // Create dataset folder AND videos subfolder immediately
  const datasetDir = path.join(dataDir, recordingFileName);
  const videoDir = path.join(datasetDir, 'videos');

  try {
      fs.mkdirSync(datasetDir, { recursive: true });
      fs.mkdirSync(videoDir, { recursive: true }); // Create video subdir now
      console.log(`Started recording. Directories created: ${datasetDir} and ${videoDir}`);
      return recordingFileName;
  } catch (error) {
      console.error("Error creating recording directories:", error);
      isRecording = false; // Rollback recording state if directory creation fails
      recordingStartTime = null;
      recordingFileName = '';
      return null; // Indicate failure
  }
}

function stopRecording() {
  isRecording = false;
  console.log(`Stopped recording to ${recordingFileName}`);
  const stoppedFileName = recordingFileName;
  recordingFileName = '';
  recordingStartTime = null;
  return stoppedFileName;
}

function updateDeviceStatus(deviceId) {
  connectedDevices.set(deviceId, { lastSeen: Date.now(), id: deviceId });
  io.emit('deviceCount', connectedDevices.size);
}

function saveSensorDataToCsv(deviceId, timestamp, data) {
  if (!isRecording || !recordingFileName) return;

  const csvLine = `${timestamp},${deviceId},${data.ax},${data.ay},${data.az},${data.gx},${data.gy},${data.gz},${data.mx},${data.my},${data.mz}\n`;

  const datasetDir = path.join(dataDir, recordingFileName);
  const csvFilePath = path.join(datasetDir, `device_${deviceId}.csv`);

  try {
      // Ensure the dataset directory exists
      if (!fs.existsSync(datasetDir)) {
        fs.mkdirSync(datasetDir, { recursive: true });
      }
      
      // Write header if file doesn't exist or is empty
      if (!fs.existsSync(csvFilePath) || fs.statSync(csvFilePath).size === 0) {
          fs.writeFileSync(csvFilePath, createCsvHeader());
      }
      fs.appendFileSync(csvFilePath, csvLine);
  } catch (error) {
      console.error(`Error writing sensor data to CSV for device ${deviceId}:`, error);
  }
}

function broadcastSensorData(deviceId, data) {
  // only for visualisation
  io.emit('sensorData', { id: deviceId, ax: data.ax, ay: data.ay});
}

// --- UDP Server ---
udpServer.on('error', (err) => {
  console.error(`UDP server error:\n${err.stack}`);
  try {
      udpServer.close(); // Close if error is critical
  } catch (closeErr) { console.error("Error closing UDP server:", closeErr);}
});

udpServer.on('message', (msg, rinfo) => {
  // console.log(`Received UDP packet from ${rinfo.address}:${rinfo.port} of size ${msg.length} bytes`);

  try {
    const deviceId = msg.readUInt8(0);
    const numReadings = msg.readUInt8(1);

    // Track readings for device ID 1
    if (deviceId === 1) {
      device1ReadingsCount += numReadings;
    }

    if (numReadings !== READINGS_PER_PACKET) {
      console.warn(`Device ${deviceId} UDP: Unexpected reading count: ${numReadings}, expected ${READINGS_PER_PACKET}.`);
      return;
    }

    const sensorReadingSize = 8 + (4 * 9); // timestamp (8) + 9 float values (4 each)
    const expectedPacketSize = 2 + (numReadings * sensorReadingSize);

     // Check if packet size matches expectation
     if (msg.length !== expectedPacketSize) {
         console.warn(`Device ${deviceId} UDP: Packet size mismatch. Expected ${expectedPacketSize}, got ${msg.length}.`);
         return;
     }

    // console.log(`Device ${deviceId} UDP: Processing packet with ${numReadings} readings`);
    updateDeviceStatus(deviceId);

    for (let i = 0; i < numReadings; i++) {
      const offset = 2 + (i * sensorReadingSize);

      const timestamp = Number(msg.readBigUInt64LE(offset)); // Relative timestamp from device
      const ax = msg.readFloatLE(offset + 8);
      const ay = msg.readFloatLE(offset + 12);
      const az = msg.readFloatLE(offset + 16);
      const gx = msg.readFloatLE(offset + 20);
      const gy = msg.readFloatLE(offset + 24);
      const gz = msg.readFloatLE(offset + 28);
      const mx = msg.readFloatLE(offset + 32);
      const my = msg.readFloatLE(offset + 36);
      const mz = msg.readFloatLE(offset + 40);

      const sensorData = { ax, ay, az, gx, gy, gz, mx, my, mz };
      const absoluteTimestamp = recordingStartTime + timestamp;
      saveSensorDataToCsv(deviceId, absoluteTimestamp, sensorData);

      // Broadcast only the last reading of the packet
      if (i === numReadings - 1) {
        broadcastSensorData(deviceId, sensorData);
      }
    }
  } catch (error) {
    console.error(`Error processing UDP packet from ${rinfo.address}:${rinfo.port}:`, error);
  }
});

udpServer.on('listening', () => {
  const address = udpServer.address();
  console.log(`UDP server listening on ${address.address}:${address.port}`);
});

// --- NTP Server Implementation ---
const NTP_PORT = 5123; // Non-root port for NTP-like service

ntpServer.on('error', (err) => {
  console.error(`NTP server error:\n${err.stack}`);
  ntpServer.close();
});

ntpServer.on('message', (msg, rinfo) => {
  try {
    console.log(`Received NTP request from ${rinfo.address}:${rinfo.port}`);
    
    // Create NTP response packet
    const response = Buffer.alloc(48);
    
    // Set basic header fields (LI=0, Version=4, Mode=4 for server response)
    response[0] = 0x24; // 00100100 in binary (LI=0, VN=4, Mode=4)
    response[1] = 1;    // Stratum 1 (primary reference)
    response[2] = 6;    // Polling interval
    response[3] = 0xEC; // Clock precision
    
    // Root delay and root dispersion set to small values
    response.writeUInt32BE(0x00000008, 4); // Root delay
    response.writeUInt32BE(0x00000008, 8); // Root dispersion
    
    // Reference identifier (ASCII "GPS" for GPS time source)
    response.write('GPS ', 12);
    
    const now = Date.now();
    const nowSeconds = Math.floor(now / 1000);
    const nowMilliseconds = now % 1000;
    
    // Convert to NTP format (seconds since 1900-01-01)
    const ntpEpochOffset = 2208988800; // Seconds between 1900 and 1970
    const ntpSeconds = nowSeconds + ntpEpochOffset;
    
    // Convert milliseconds to NTP fraction (2^32 scale)
    const ntpFraction = Math.round(nowMilliseconds * 4294967.296); // 2^32 / 1000
    
    // Reference timestamp (time the system clock was last set or corrected)
    response.writeUInt32BE(ntpSeconds, 16);
    response.writeUInt32BE(ntpFraction, 20);
    
    // Origin timestamp (from client request)
    if (msg.length >= 48) {
      msg.copy(response, 24, 40, 48); // Copy client's transmit timestamp to origin timestamp
    }
    
    // Receive timestamp (time the request arrived at the server)
    response.writeUInt32BE(ntpSeconds, 32);
    response.writeUInt32BE(ntpFraction, 36);
    
    // Transmit timestamp (time the reply departed the server)
    response.writeUInt32BE(ntpSeconds, 40);
    response.writeUInt32BE(ntpFraction, 44);
    
    ntpServer.send(response, 0, response.length, rinfo.port, rinfo.address, (err) => {
      if (err) {
        console.error('Error sending NTP response:', err);
      } else {
        console.log(`Sending NTP timestamp: ${ntpSeconds}.${ntpFraction} to ${rinfo.address}:${rinfo.port}`);
      }
    });
  } catch (error) {
    console.error('Error processing NTP request:', error);
  }
});

ntpServer.on('listening', () => {
  const address = ntpServer.address();
  console.log(`NTP-like server listening on ${address.address}:${address.port}`);
});

// Bind the NTP server to its port
try {
  ntpServer.bind(NTP_PORT);
} catch (bindErr) {
  console.error(`Failed to bind NTP-like server to port ${NTP_PORT}:`, bindErr);
}


// --- HTTP & API Endpoints ---
app.get('/api/server-time', (req, res) => {
  const now = Date.now();
  const ntpEpochOffset = 2208988800; // Seconds between 1900 and 1970
  
  res.json({
    systemTime: now,
    unixTimestamp: Math.floor(now / 1000),
    ntpTimestamp: Math.floor(now / 1000) + ntpEpochOffset,
    isoTime: new Date(now).toISOString(),
    ntpServerPort: NTP_PORT
  });
});

app.post('/api/start-recording', (req, res) => {
  const { datasetName } = req.body; // Get optional name from request

  if (isRecording) {
    return res.status(400).json({ success: false, message: 'Recording already in progress' });
  }

  const generatedFileName = startRecording(datasetName);

  if (generatedFileName) {
      io.emit('recordingStatus', { isRecording: true, fileName: generatedFileName });
      res.json({ success: true, fileName: generatedFileName });
  } else {
      res.status(500).json({ success: false, message: 'Failed to create recording directories' });
  }
});


app.post('/api/stop-recording', (req, res) => {
  if (!isRecording) {
    return res.status(400).json({ success: false, message: 'No recording in progress' });
  }
  const stoppedFileName = stopRecording();
  io.emit('recordingStatus', { isRecording: false, fileName: stoppedFileName }); // Send back the name of the stopped recording
  res.json({ success: true, fileName: stoppedFileName });
});

app.get('/api/status', (req, res) => {
  try {
      res.json({
        isRecording,
        deviceCount: connectedDevices.size,
        // Convert map values to array safely
        devices: Array.from(connectedDevices.values()),
        recordingFileName, // Send the current recording folder name
        ntpServerPort: NTP_PORT // Add NTP server port
      });
  } catch (error) {
      console.error("Error generating API status:", error);
      res.status(500).json({ error: "Failed to generate status" });
  }
});

app.get('/api/recordings', (req, res) => {
  fs.readdir(dataDir, { withFileTypes: true }, (err, dirents) => { // Use withFileTypes
    if (err) {
        console.error("Error reading recordings directory:", err);
        return res.status(500).json({ error: 'Failed to read recordings directory' });
    }

    // Filter for directories (dataset folders)
    const datasets = dirents
      .filter(dirent => dirent.isDirectory())
      .map(dirent => dirent.name)
      .sort() // Sort alphabetically
      .reverse(); // Newest first if timestamp naming is used

    res.json({ recordings: datasets });
  });
});

app.get('/api/download/:datasetName', (req, res) => {
    const datasetName = req.params.datasetName;
    // Basic validation/sanitization of datasetName to prevent path traversal
    if (!datasetName || datasetName.includes('..') || datasetName.includes('/')) {
        return res.status(400).json({ error: 'Invalid dataset name' });
    }
    const datasetPath = path.join(dataDir, datasetName);

  fs.access(datasetPath, fs.constants.R_OK, (err) => {
      if (err) {
          console.error(`Download error: Dataset not found or not readable: ${datasetPath}`, err);
          return res.status(404).json({ error: 'Dataset not found' });
      }

      const archive = archiver('zip', { zlib: { level: 9 } });

      // Set headers for download
      res.attachment(`${datasetName}.zip`);

      // Handle archive events
      archive.on('warning', function(err) {
          if (err.code === 'ENOENT') {
              console.warn('Archiver warning:', err);
          } else {
              console.error('Archiver error:', err);
              res.status(500).json({ error: 'Failed to create archive' });
          }
      });
       archive.on('error', function(err) {
           console.error('Archiver critical error:', err);
           res.status(500).json({ error: 'Failed to create archive' });
       });

      // Pipe archive data to the response
      archive.pipe(res);

      // Add the directory contents to the archive
      // The second argument `false` stores files directly in the zip root
      archive.directory(datasetPath, false);

      // Finalize the archive (starts the process)
      archive.finalize();
  });
});


app.post('/api/upload-video', function(req, res) {
  console.log("Received /api/upload-video request");
  console.log("Content-Type:", req.headers['content-type']);
  
  // Use busboy to parse the multipart form data
  const busboy = require('busboy');
  const bb = busboy({ headers: req.headers });
  
  let fileName = null;
  const fields = {};
  let fileData = null;
  
  bb.on('field', (name, val) => {
    fields[name] = val;
    if (name === 'fileName') {
      fileName = val;
    }
  });
  
  bb.on('file', (name, file, info) => {
    const { filename, encoding, mimeType } = info;
    console.log(`File received: ${name}, filename=${filename || 'recording.mp4'}, mimeType=${mimeType}`);
    
    const fileExtension = filename ? filename.split('.').pop() : 'mp4';
    
    if (!fileName) {
      console.error('Received file but no fileName field yet - waiting for fields to complete');
      // Continue processing, we'll check for fileName in the 'finish' event
    }
    
    // Prepare for saving (will actually save only if fileName is available)
    const datasetDir = path.join(dataDir, fileName || 'temp');
    const videoDir = path.join(datasetDir, 'videos');
    
    try {
      fs.mkdirSync(videoDir, { recursive: true });
      
      // Generate a unique filename with the original extension
      const saveTo = path.join(videoDir, `${Date.now()}_recording.${fileExtension}`);
      console.log(`Saving file to: ${saveTo}`);
      
      fileData = { 
        path: saveTo, 
        mimetype: mimeType,
        extension: fileExtension
      };
      
      // Pipe the file to disk
      const writeStream = fs.createWriteStream(saveTo);
      file.pipe(writeStream);
      
      writeStream.on('finish', () => {
        console.log(`File saved to: ${saveTo}`);
      });
      
      writeStream.on('error', (err) => {
        console.error(`Error saving file: ${err.message}`);
        fileData = null;
      });
    } catch (err) {
      console.error(`Error creating directories: ${err.message}`);
      fileData = null;
    }
  });
  
  bb.on('finish', () => {
    console.log('Busboy finished parsing form');
    console.log('Fields received:', Object.keys(fields));
    
    if (!fileName) {
      return res.status(400).json({
        success: false,
        message: 'Missing fileName parameter in request'
      });
    }
    
    if (!fileData) {
      return res.status(400).json({
        success: false,
        message: 'No video file received or error saving file'
      });
    }
    
    try {
      // Process timestamps and other metadata
      const datasetDir = path.join(dataDir, fileName);
      const videoDir = path.join(datasetDir, 'videos');
      
      if (fields.timestamps) {
        const timestampJsonFile = path.join(videoDir, 'video_timestamps.json');
        
        try {
          let timestampsData = JSON.parse(fields.timestamps);
          fs.writeFileSync(timestampJsonFile, JSON.stringify(timestampsData, null, 2));
          console.log(`Timestamps saved to: ${timestampJsonFile}`);
          
          // Extract and save event markers
          if (timestampsData.events && timestampsData.events.length > 0) {
            const eventsFile = path.join(datasetDir, 'event_markers.json');
            fs.writeFileSync(eventsFile, JSON.stringify(timestampsData.events, null, 2));
            console.log(`Event markers saved to: ${eventsFile} (${timestampsData.events.length} events)`);
          }
        } catch (parseErr) {
          console.warn("Could not parse timestamps JSON:", parseErr.message);
          // Save original timestamps as fallback
          fs.writeFileSync(timestampJsonFile, fields.timestamps);
        }
      } else {
        console.warn('No timestamps provided with the video');
      }
      
      res.json({
        success: true,
        message: 'Video and timestamps uploaded successfully',
        file: path.basename(fileData.path)
      });
      
    } catch (error) {
      console.error('Error processing uploaded files:', error);
      res.status(500).json({
        success: false,
        message: `Error saving video or timestamps: ${error.message}`
      });
    }
  });
  
  bb.on('error', (err) => {
    console.error('Busboy error:', err);
    res.status(400).json({
      success: false,
      message: `Error parsing form data: ${err.message}`
    });
  });
  
  // Pipe the request to busboy for processing
  req.pipe(bb);
});

// WebSocket Handling
io.on('connection', (socket) => {
  console.log(`Web client connected: ${socket.id}`);
  socket.emit('recordingStatus', { isRecording, fileName: recordingFileName });
  socket.emit('deviceCount', connectedDevices.size);
  socket.emit('deviceList', Array.from(connectedDevices.values()));

  socket.on('disconnect', (reason) => {
      console.log(`Web client disconnected: ${socket.id}, Reason: ${reason}`);
  });
});

// Clean inactive devices
setInterval(() => {
  const now = Date.now();
  let changed = false;
  connectedDevices.forEach((device, id) => {
    // Timeout 15 seconds
    if (now - device.lastSeen > 15000) {
        console.log(`Device ${id} timed out. Last seen ${Math.round((now - device.lastSeen)/1000)}s ago.`);
        connectedDevices.delete(id);
        io.emit('deviceDisconnected', id); // Notify frontend
        changed = true;
    }
  });
  if (changed) {
      io.emit('deviceCount', connectedDevices.size);
  }
}, 10000); // Check every 10 seconds

// Check device 1 sampling rate every 5 seconds
setInterval(() => {
  const now = Date.now();
  const elapsedSeconds = (now - device1LastChecked) / 1000;
  const samplingRate = device1ReadingsCount / elapsedSeconds;
  console.log(`Device 1 sampling rate: ${samplingRate.toFixed(2)} readings/second`);
  device1ReadingsCount = 0;
  device1LastChecked = now;
}, 5000); // Check every 5 seconds

// Start Servers
const HTTP_PORT = process.env.PORT || 3001; // Use environment variable or default
const UDP_PORT = 3000;

httpServer.listen(HTTP_PORT, () => console.log(`HTTP server listening on port ${HTTP_PORT}`));

try {
    udpServer.bind(UDP_PORT);
} catch (bindErr) {
    console.error(`Failed to bind UDP server to port ${UDP_PORT}:`, bindErr);
    process.exit(1);
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

function shutdown() {
    console.log('Shutting down servers...');
    udpServer.close(() => console.log('UDP server closed.'));
    ntpServer.close(() => console.log('NTP server closed.'));
    httpServer.close(() => {
        console.log('HTTP server closed.');
        process.exit(0);
    });

    // Force shutdown after a 2 seconds timeout
    setTimeout(() => {
        console.error('Could not close connections in time, forcing shutdown.');
        process.exit(1);
    }, 2000);
}