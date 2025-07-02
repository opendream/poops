# BLAST API Server

A simple Node.js server that provides a REST API interface for BLAST (Basic Local Alignment Search Tool) CLI commands.

## Installation

```bash
cd blast_api
npm install
```

## Prerequisites

- BLAST+ tools must be installed on the system (`blastn` command available in PATH)
- Node.js 14+ installed

## Usage

Start the server:

```bash
npm start
```

For development with auto-reload:

```bash
npm run dev
```

## API Endpoints

### Health Check

```
GET /health
```

Returns server status.

### BLAST Query

```
POST /blast
```

Execute a BLAST search against a specified database.

**Request:**
- Method: `POST`
- Content-Type: `multipart/form-data`
- Required file field: `query` (FASTA format file)
- Optional body parameters:
  - `db` (string): Database name (default: "viral_db")
  - `max_target_seqs` (number): Maximum number of aligned sequences (default: 3)
  - `evalue` (string): Expectation value threshold (default: "1e-10")
  - `num_threads` (number): Number of threads for BLAST (default: 8)

**Example using curl:**

```bash
curl -X POST http://localhost:3000/blast \
  -F "query=@contigs.fasta" \
  -F "db=viral_db" \
  -F "max_target_seqs=3" \
  -F "evalue=1e-10" \
  -F "num_threads=8"
```

**Response:**

```json
{
  "success": true,
  "results": [
    {
      "query_id": "contig_1",
      "subject_id": "NC_001234.1",
      "percent_identity": 98.5,
      "alignment_length": 1500,
      "mismatches": 20,
      "gap_opens": 2,
      "q_start": 1,
      "q_end": 1500,
      "s_start": 100,
      "s_end": 1599,
      "evalue": 0.0,
      "bit_score": 2500.5,
      "subject_tax_id": "12345",
      "subject_sci_name": "Virus name",
      "subject_common_name": "Common name",
      "subject_title": "Complete genome",
      "query_length": 1500,
      "subject_length": 5000
    }
  ],
  "total_hits": 1,
  "parameters": {
    "database": "viral_db",
    "max_target_seqs": 3,
    "evalue": "1e-10",
    "num_threads": 8
  }
}
```

## Environment Variables

### Application Variables
- `PORT`: Server port (default: 3000)
- `BLAST_DB_PATH`: Path to BLAST databases directory (used in Docker, default: none)

### Docker Compose Variables
Create a `.env` file based on `.env.sample` to customize the Docker deployment:

- `BLAST_API_HOST_PORT`: Host port to expose (default: 3300)
- `BLAST_API_CONTAINER_PORT`: Container internal port (default: 3300)
- `BLAST_DB_HOST_PATH`: Host path to BLAST databases (default: ../storage/blastdb)
- `BLAST_DB_CONTAINER_PATH`: Container path for BLAST databases (default: /blast_db)
- `BLAST_API_RESTART_POLICY`: Docker restart policy (default: unless-stopped)

## Docker Deployment

### Build and run with Docker:

```bash
docker build -t blast-api .
docker run -p 3000:3000 -v /path/to/blast/databases:/blast_db blast-api
```

### Using Docker Compose:

1. Copy `.env.sample` to `.env` and configure your settings:

```bash
cp .env.sample .env
# Edit .env to set your custom ports and paths
```

2. Run:

```bash
docker-compose up -d
```

The Docker image includes BLAST+ tools, so no separate installation is needed.

## Notes

- The server automatically cleans up uploaded files after processing
- Only FASTA format files (.fasta, .fa, .fna) are accepted
- Results are returned in parsed JSON format for easy consumption