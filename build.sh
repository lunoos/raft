#!/bin/bash

# Build script for Raft implementation

echo "Building Raft implementation..."

# Create output directory
mkdir -p out

# Compile Java files
javac -d out src/main/java/raft/*.java

if [ $? -eq 0 ]; then
    echo "Build successful!"
    echo ""
    echo "To run the demo:"
    echo "  java -cp out raft.RaftDemo"
else
    echo "Build failed!"
    exit 1
fi

