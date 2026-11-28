const multer = require('multer');
const multerS3 = require('multer-s3');
const { v4: uuidv4 } = require('uuid');
const path = require('path');
const fs = require('fs');
const { s3Client } = require('../../shared/awsClients');
const config = require('../../shared/config');

// Ensure local simulated storage directory exists for offline standalone runs
const localUploadsDir = path.join(__dirname, '..', '..', 'uploads');
if (!fs.existsSync(localUploadsDir)) {
  fs.mkdirSync(localUploadsDir, { recursive: true });
}

// 1. S3 Storage Engine for Production & LocalStack
const s3Storage = multerS3({
  s3: s3Client,
  bucket: config.s3.bucketName,
  contentType: multerS3.AUTO_CONTENT_TYPE,
  metadata: function (req, file, cb) {
    cb(null, {
      originalName: encodeURIComponent(file.originalname),
      uploadedAt: new Date().toISOString(),
      clientIp: req.ip || req.connection.remoteAddress || 'unknown'
    });
  },
  key: function (req, file, cb) {
    const fileExt = path.extname(file.originalname);
    const uniqueId = uuidv4();
    const s3Key = `uploads/${Date.now()}-${uniqueId}${fileExt}`;
    cb(null, s3Key);
  }
});

// 2. Local Fallback Disk Storage Engine for running standalone without Docker/AWS
const diskStorage = multer.diskStorage({
  destination: function (req, file, cb) {
    cb(null, localUploadsDir);
  },
  filename: function (req, file, cb) {
    const fileExt = path.extname(file.originalname);
    const uniqueId = uuidv4();
    const fileName = `${Date.now()}-${uniqueId}${fileExt}`;
    cb(null, fileName);
  }
});

// Custom hybrid storage engine: streams to S3 if reachable, falls back to disk simulation
const hybridStorage = {
  _handleFile: function (req, file, cb) {
    // Attempt S3 storage first
    s3Storage._handleFile(req, file, (err, s3Info) => {
      if (err) {
        console.warn(`[Storage Fallback] S3 storage unavailable (${err.message}). Storing in local uploads/ directory.`);
        diskStorage._handleFile(req, file, (diskErr, diskInfo) => {
          if (diskErr) return cb(diskErr);
          // Standardize response structure so downstream code stays identical
          diskInfo.bucket = 'local-simulated-s3';
          diskInfo.key = `uploads/${diskInfo.filename}`;
          diskInfo.location = diskInfo.path;
          diskInfo.storageMode = 'local_simulation';
          cb(null, diskInfo);
        });
      } else {
        s3Info.storageMode = 'aws_s3';
        cb(null, s3Info);
      }
    });
  },
  _removeFile: function (req, file, cb) {
    s3Storage._removeFile(req, file, () => {
      diskStorage._removeFile(req, file, cb);
    });
  }
};

const uploadToS3 = multer({
  storage: hybridStorage,
  limits: {
    fileSize: 100 * 1024 * 1024, // 100 MB max file size
  }
});

module.exports = {
  uploadToS3,
};

