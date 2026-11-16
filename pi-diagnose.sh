#!/bin/bash
# Run this on the Raspberry Pi to diagnose the RTSP auth failure
# Usage: bash pi-diagnose.sh

IP="10.10.10.187"
USER="admin"
PASS="Cpteam@301"

echo "============================================"
echo " STEP 1: Check git commit on Pi"
echo "============================================"
git log -n 1 --oneline

echo ""
echo "============================================"
echo " STEP 2: Verify new encoding fix is loaded"
echo "============================================"
grep -n "last" phase1/rtsp-resolver.js | head -5
echo "--- Should show 'last @' comment if fix is applied ---"

echo ""
echo "============================================"
echo " STEP 3: ffmpeg version on Pi"
echo "============================================"
ffmpeg -version 2>&1 | head -3

echo ""
echo "============================================"
echo " STEP 4: Test raw RTSP with @ in password (not encoded)"
echo " Using last-@ URL parsing"
echo "============================================"
echo "Testing: rtsp://admin:Cpteam@301@${IP}:554/Streaming/Channels/101"
ffmpeg -v error -rtsp_transport tcp \
    -i "rtsp://admin:Cpteam@301@${IP}:554/Streaming/Channels/101" \
    -t 2 -f null - 2>&1
echo "Exit code (0=OK): $?"

echo ""
echo "============================================"
echo " STEP 5: Test with percent-encoded @ (old way)"
echo "============================================"
echo "Testing: rtsp://admin:Cpteam%40301@${IP}:554/Streaming/Channels/101"
ffmpeg -v error -rtsp_transport tcp \
    -i "rtsp://admin:Cpteam%40301@${IP}:554/Streaming/Channels/101" \
    -t 2 -f null - 2>&1
echo "Exit code (0=OK): $?"

echo ""
echo "============================================"
echo " STEP 6: Get exact WWW-Authenticate header from camera"
echo " (Shows if camera wants MD5 or SHA-256)"
echo "============================================"
# Use ffmpeg debug to see the full 401 response headers
ffmpeg -v debug -rtsp_transport tcp \
    -i "rtsp://admin:Cpteam@301@${IP}:554/Streaming/Channels/101" \
    -t 1 -f null - 2>&1 | grep -i "authenticate\|401\|realm\|algorithm\|nonce\|digest\|basic" | head -20

echo ""
echo "============================================"
echo " DONE"
echo "============================================"
