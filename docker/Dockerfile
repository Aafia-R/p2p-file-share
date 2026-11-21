
FROM python:3.11-slim

# Install tc for network emulation experiments.
RUN apt-get update \
    && apt-get install -y --no-install-recommends iproute2 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Show Python output immediately in Docker logs.
ENV PYTHONUNBUFFERED=1

# Copy the project, excluding files listed in .dockerignore.
COPY . .

# Tracker and peer ports.
EXPOSE 9000 9001 9101 9102

# Default process: tracker.
# Peer containers override this command at startup.
CMD ["python", "-m", "tracker.tracker"]
