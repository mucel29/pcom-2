#!/bin/bash

sudo sysctl -w net.ipv4.tcp_rmem='4096 87380 8388608'
sudo python3 test.py
