const express = require('express');
const multer = require('multer');
const cors = require('cors');
const { spawn } = require('child_process');
const fs = require('fs').promises;
const path = require('path');
const crypto = require('crypto');

const app = express();
const PORT = process.env.PORT || 3000;

// Verbose logging middleware
app.use((req, res, next) => {
  console.log('--- Incoming Request ---');
  console.log('Time:', new Date().toISOString());
  console.log('Method:', req.method);
  console.log('URL:', req.originalUrl);
  console.log('Headers:', req.headers);
  console.log('Query:', req.query);
  // Only log body for non-GET requests (body may not be parsed yet for multipart)
  if (req.method !== 'GET') {
    // For multipart/form-data, body will be available after multer
    if (req.is('application/json')) {
      console.log('Body:', req.body);
    } else {
      console.log('Body: [possibly multipart/form-data or not yet parsed]');
    }
  }
  console.log('-----------------------');
  next();
});

// Middleware
app.use(cors());
app.use(express.json());

// Configure multer for file uploads
const storage = multer.diskStorage({
  destination: async (req, file, cb) => {
    const uploadDir = path.join(__dirname, 'uploads');
    await fs.mkdir(uploadDir, { recursive: true });
    cb(null, uploadDir);
  },
  filename: (req, file, cb) => {
    const uniqueSuffix = crypto.randomBytes(6).toString('hex');
    cb(null, `${uniqueSuffix}-${file.originalname}`);
  }
});

const upload = multer({
  storage,
  fileFilter: (req, file, cb) => {
    // Only accept FASTA files
    if (file.mimetype === 'text/plain' ||
        file.originalname.endsWith('.fasta') ||
        file.originalname.endsWith('.fa') ||
        file.originalname.endsWith('.fna')) {
      cb(null, true);
    } else {
      cb(new Error('Only FASTA files are allowed'));
    }
  }
});

// Health check endpoint
app.get('/health', (req, res) => {
  res.json({ status: 'ok', service: 'blast-api' });
});

// Main BLAST endpoint
app.post('/blast', upload.single('query'), async (req, res) => {
  if (!req.file) {
    return res.status(400).json({ error: 'No query file provided' });
  }

  const queryPath = req.file.path;
  const outputPath = path.join(path.dirname(queryPath), `${req.file.filename}-results.tsv`);

  // Extract parameters from request body
  const {
    db = 'nt_viruses',
    max_target_seqs = 3,
    evalue = '1e-10',
    num_threads = -1,
  } = req.body;


  // Handle database path for Docker environment
  const dbPath = process.env.BLAST_DB_PATH || '/blast_db'

  // Build BLAST command
  const blastArgs = [
    '-query', queryPath,
    '-db', db,
    '-outfmt', '6 qseqid sseqid pident length mismatch gapopen qstart qend sstart send qcovs evalue bitscore staxid ssciname scomname stitle qlen slen',
    '-max_target_seqs', String(max_target_seqs),
    '-evalue', String(evalue),
    ...(num_threads > 0 ? ['-num_threads', String(num_threads)] : []),
    '-out', outputPath
  ];

  console.log(`DEBUG: dbPath:${dbPath} queryPath:${queryPath} db:${db}`)
  try {
    // Execute BLAST command
    const blast = spawn('blastn', blastArgs, {
      env: {
        BLASTDB: dbPath,
      }
    });

    let stderr = '';

    blast.stderr.on('data', (data) => {
      stderr += data.toString();
    });

    blast.on('error', (error) => {
      console.error('BLAST execution error:', error);
      cleanup(queryPath, outputPath);
      res.status(500).json({
        error: 'Failed to execute BLAST',
        details: error.message
      });
    });

    blast.on('close', async (code) => {
      if (code !== 0) {
        console.error('BLAST failed with code:', code);
        console.error('STDERR:', stderr);
        await cleanup(queryPath, outputPath);
        return res.status(500).json({
          error: 'BLAST execution failed',
          code,
          stderr,
          debug: {
            dbPath,
            queryPath,
            db,
            blastArgs,
          }
        });
      }

      try {
        // Read and parse results
        const results = await fs.readFile(outputPath, 'utf8');
        const lines = results.trim().split('\n').filter(line => line);

        const parsedResults = lines.map(line => {
          const fields = line.split('\t');
          return {
            query_id: fields[0],
            subject_id: fields[1],
            percent_identity: parseFloat(fields[2]),
            alignment_length: parseInt(fields[3]),
            mismatches: parseInt(fields[4]),
            gap_opens: parseInt(fields[5]),
            q_start: parseInt(fields[6]),
            q_end: parseInt(fields[7]),
            s_start: parseInt(fields[8]),
            s_end: parseInt(fields[9]),
            qcovs: parseInt(fields[10]),
            evalue: parseFloat(fields[11]),
            bit_score: parseFloat(fields[12]),
            subject_tax_id: fields[13],
            subject_sci_name: fields[14],
            subject_common_name: fields[15],
            subject_title: fields[16],
            query_length: parseInt(fields[17]),
            subject_length: parseInt(fields[18])
          };
        });

        // Clean up files
        await cleanup(queryPath, outputPath);

        res.json({
          success: true,
          results: parsedResults,
          total_hits: parsedResults.length,
          parameters: {
            database: db,
            max_target_seqs,
            evalue,
            num_threads
          }
        });

      } catch (error) {
        console.error('Error processing results:', error);
        await cleanup(queryPath, outputPath);
        res.status(500).json({
          error: 'Failed to process BLAST results',
          details: error.message
        });
      }
    });

  } catch (error) {
    console.error('Unexpected error:', error);
    await cleanup(queryPath, outputPath);
    res.status(500).json({
      error: 'Unexpected server error',
      details: error.message
    });
  }
});

// Cleanup helper function
async function cleanup(...files) {
  for (const file of files) {
    try {
      await fs.unlink(file);
    } catch (error) {
      console.error(`Failed to delete ${file}:`, error.message);
    }
  }
}

// Error handling middleware
app.use((error, req, res, next) => {
  if (error instanceof multer.MulterError) {
    return res.status(400).json({ error: error.message });
  }
  res.status(500).json({ error: error.message });
});

// Start server
app.listen(PORT, () => {
  console.log(`BLAST API server running on port ${PORT}`);
  console.log(`Health check: http://localhost:${PORT}/health`);
  console.log(`BLAST endpoint: POST http://localhost:${PORT}/blast`);
});
