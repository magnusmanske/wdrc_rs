#!/usr/bin/env bash
# Deploy and restart toolforge services
ssh login.toolforge.org 'become wdrc bash -lc "cd ~/wdrc_rs/ && git pull && ./build.sh && ./restart.sh && ./webservice.sh && echo \"OK\""'
