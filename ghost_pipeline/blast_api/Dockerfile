# Use Ubuntu as base image to have apt-get for BLAST installation
FROM ubuntu:22.04

# Install Node.js and BLAST+
RUN apt-get update && apt-get install -y \
    curl \
    ncbi-blast+ \
    && curl -fsSL https://deb.nodesource.com/setup_22.x | bash - \
    && apt-get install -y nodejs \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && echo "BLAST installed at: $(which blastn)"

# Create app directory
WORKDIR /app

# Copy package files
COPY package*.json ./

# Install dependencies
RUN npm ci --only=production

# Copy application files
COPY . .

# Create uploads directory
RUN mkdir -p uploads

# Expose port
EXPOSE 3000

# Run the server
CMD ["node", "server.js"]