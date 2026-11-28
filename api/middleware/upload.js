const multer = require('multer');
const multerS3 = require('multer-s3');
const { v4: uuidv4 } = require('uuid');
const path = require('path');
const { s3Client } = require('../../shared/awsClients');
const config = require('../../shared/config');

/**
 * S3-only storage. There is deliberately NO local-disk fallback: if S3 is
 * unreachable the upload fails with a 503 instead of returning a fake
 * 202 "success" for a file the worker can never process (previously the
 * file was silently written to local disk under a bucket that does not
 * exist and the status stayed QUEUED forever).
 */

// File types the pipeline can actually analyse. Validated by MIME type AND
// extension — the dashboard advertises exactly these types.
const ALLOWED_TYPES = new Map([
  ['.json', 'application/json'],
  ['.csv', 'text/csv'],
  ['.txt', 'text/plain'],
  ['.log', 'text/plain'],
  ['.pdf', 'application/pdf'],
]);

function fileFilter(req, file, cb) {
  const ext = path.extname(file.originalname).toLowerCase();
  const expectedMime = ALLOWED_TYPES.get(ext);
  if (!expectedMime || file.mimetype !== expectedMime) {
    const err = new Error(
      `Unsupported file type "${file.originalname}". Allowed: JSON, CSV, TXT, LOG, PDF.`
    );
    err.code = 'UNSUPPORTED_FILE_TYPE';
    return cb(err, false);
  }
  return cb(null, true);
}

const s3Storage = multerS3({
  s3: s3Client,
  bucket: config.s3.bucketName,
  contentType: multerS3.AUTO_CONTENT_TYPE,
  metadata: function (req, file, cb) {
    cb(null, {
      originalName: encodeURIComponent(file.originalname),
      uploadedAt: new Date().toISOString(),
      clientIp: req.ip || req.connection.remoteAddress || 'unknown',
    });
  },
  key: function (req, file, cb) {
    const fileExt = path.extname(file.originalname);
    const uniqueId = uuidv4();
    const s3Key = `uploads/${Date.now()}-${uniqueId}${fileExt}`;
    cb(null, s3Key);
  },
});

const uploadToS3 = multer({
  storage: s3Storage,
  limits: {
    fileSize: config.upload.maxFileSizeMB * 1024 * 1024,
  },
  fileFilter,
});

module.exports = {
  uploadToS3,
  // Exported for tests / documentation.
  ALLOWED_TYPES,
};
