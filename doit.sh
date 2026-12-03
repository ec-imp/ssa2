#!/usr/bin/env bash
set -e  # Stop immediately if any compilation command fails

BUILD_DIR="build"
TARGET="$BUILD_DIR/program"

# Create the output directory if it doesn't exist
mkdir -p "$BUILD_DIR"

# Compile all .c files in the current directory into the build folder

for file in *.c; do
    gcc -Wall -Wextra -g "$file" -o "$BUILD_DIR/${file%.c}"
done

echo "Build complete: $TARGET"
