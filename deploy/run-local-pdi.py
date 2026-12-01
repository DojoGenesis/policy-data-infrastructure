#!/usr/bin/env python3
"""Start a PDI binary against a scratch database on this machine, without ever printing the connection string.

usage: run-local-pdi.py <binary> <port> <logfile> [--pid-file PATH] [--fake-chat]

The connection URL comes from the environment variable PDI_LOCAL_DATABASE_URL and from nowhere else:
no file is read. It is passed to the child process only, never printed. The script refuses:
  - a missing PDI_LOCAL_DATABASE_URL;
  - a database named "pdi" (the name production uses);
  - a URL equal to PDI_TEST_DATABASE_URL (the store tests wipe that database);
  - a URL whose host is not a loopback address.
The child process gets no DOJO_GATEWAY_TOKEN, OPENROUTER_API_KEY, PDI_RUN_TOKEN or
PDI_TEST_DATABASE_URL, so a test server makes no outside calls and cannot reach the test database.
--fake-chat gives the chat proxy a dummy credential and a closed local port, to exercise its own
checks with no outside call. --pid-file records the child's pid so a caller can stop exactly that
process later.
"""
import os
import subprocess
import sys
from urllib.parse import urlsplit

args = [a for a in sys.argv[1:]]
pid_file = None
if "--pid-file" in args:
    i = args.index("--pid-file")
    try:
        pid_file = args[i + 1]
    except IndexError:
        sys.exit("--pid-file needs a path")
    del args[i:i + 2]
fake_chat = "--fake-chat" in args
args = [a for a in args if a != "--fake-chat"]
if len(args) != 3:
    sys.exit(__doc__)
binary, port, log = args

url = os.environ.get("PDI_LOCAL_DATABASE_URL", "")
if not url:
    sys.exit("PDI_LOCAL_DATABASE_URL is not set (the URL of a scratch database on this machine)")
if url == os.environ.get("PDI_TEST_DATABASE_URL", None):
    sys.exit("refusing to run against PDI_TEST_DATABASE_URL: the store tests wipe that database")
parts = urlsplit(url)
dbname = parts.path.lstrip("/")
if not dbname or dbname == "pdi":
    sys.exit("refusing to run against a database that is unnamed or named pdi")
if (parts.hostname or "") not in ("127.0.0.1", "localhost", "::1"):
    sys.exit("refusing a database that is not on this machine (host must be 127.0.0.1, localhost or ::1)")

env = dict(os.environ)
env["PDI_DATABASE_URL"] = url
for k in ("PDI_LOCAL_DATABASE_URL", "PDI_TEST_DATABASE_URL", "DOJO_GATEWAY_TOKEN", "OPENROUTER_API_KEY", "PDI_RUN_TOKEN"):
    env.pop(k, None)  # no outside calls from a test server
if fake_chat:
    env["DOJO_GATEWAY_TOKEN"] = "dummy-not-a-secret"
    env["DOJO_GATEWAY_URL"] = "http://127.0.0.1:9"
env["PDI_PORT"] = port
env["PDI_HOST"] = env.get("PDI_HOST", "127.0.0.1")  # a test server answers this machine only
env["PDI_WARM_CACHE"] = env.get("PDI_WARM_CACHE", "off")  # a second server is also a worker on the analysis queue
out = open(log, "w")
p = subprocess.Popen([binary, "serve", "--port", port], env=env, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
if pid_file:
    with open(pid_file, "w") as f:
        f.write(str(p.pid))
print("started pid", p.pid, "db", dbname, "port", port)
