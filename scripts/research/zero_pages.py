"""Prints where a file holds whole pages of zeros. For tables that differ from their checksum in the runs of M2-08.

RocksDB writes no such pages into a table of random values, so they are data that the volume lost.
"""
import os
import sys

PAGE = 4096
path = sys.argv[1]
size = os.path.getsize(path)
runs = []
with open(path, "rb") as file:
    at = 0
    while page := file.read(PAGE):
        if not any(page):
            if runs and runs[-1][1] == at:
                runs[-1][1] = at + len(page)
            else:
                runs.append([at, at + len(page)])
        at += len(page)
blocks = os.stat(path).st_blocks * 512
print(f"{path}: {size} bytes, {blocks} on the volume, links {os.stat(path).st_nlink}, zero pages {runs[:20]}")
