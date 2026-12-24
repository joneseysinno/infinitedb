"""Run `stress full` or `stress recover` on a small tmpfs. Needs root.

usage: full_disk.py full|recover SIZE PATH_TO_STRESS   (for example 12m)
"""

import subprocess
import sys
import tempfile

command, size, stress = sys.argv[1:4]
with tempfile.TemporaryDirectory() as disk:
    subprocess.run(["mount", "-t", "tmpfs", "-o", f"size={size}", "tmpfs", disk], check=True)
    try:
        child = subprocess.Popen(
            [stress, command, f"{disk}/db"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        for line in child.stdout:
            if line.strip() == "ROOM":
                subprocess.run(["mount", "-o", "remount,size=500m", disk], check=True)
                child.stdin.write("\n")
                child.stdin.flush()
            else:
                print(line, end="")
        child.wait()
    finally:
        subprocess.run(["umount", disk], check=True)
