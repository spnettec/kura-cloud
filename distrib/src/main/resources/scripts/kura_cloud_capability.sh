#!/bin/sh
# Copyright (c) 2026 YOFC IOT and others
# SPDX-License-Identifier: EPL-2.0

# Also appended to the native postrm: dpkg has removed the addon payload by then.
case "$1" in
    install) value=true ;;
    remove)
        [ -d /opt/eclipse/kura/framework ] || exit 0
        value=false ;;
    *) exit 0 ;;
esac

exec runuser -u kurad -- python3 -IB - "$value" <<'PY'
import ctypes
import os
from pathlib import Path
import stat
import sys
import tempfile

path = Path('/opt/eclipse/kura/user/kura_custom.properties')
enabled = sys.argv[1] == 'true'
flag = b'kura.have.cloud.connection='
line = flag + (b'true\n' if enabled else b'false\n')
known = (flag + b'true\n', flag + b'false\n')

def identity(info):
    return (info.st_dev, info.st_ino, info.st_ctime_ns, info.st_size, info.st_nlink)

try:
    source = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
except FileNotFoundError:
    if not enabled:
        sys.exit(0)
    source = None

try:
    before = None
    raw = b''
    if source is not None:
        before = os.fstat(source)
        if not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid() or before.st_nlink != 1:
            sys.exit('Cloud capability requires a regular application-owned settings file with one link')
        with os.fdopen(source, 'rb', closefd=False) as stream:
            raw = stream.read()
    # Recognise the isolated line emitted by this helper and by previous packages.
    # Otherwise keep the site bytes, including Java property continuations, intact.
    prefix = raw + (b'\n\n' if raw else b'')
    for previous in known:
        if raw == previous or raw.endswith(b'\n\n' + previous):
            prefix = raw[:-len(previous)]
            break
    updated = prefix + line
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        if before is not None and identity(path.lstat()) != identity(before):
            sys.exit('Cloud settings changed during maintenance')
        if updated != raw:
            fd, tmp = tempfile.mkstemp(dir=path.parent, prefix='.kura-cloud-option-')
            try:
                with os.fdopen(fd, 'wb') as dest:
                    dest.write(updated)
                    dest.flush()
                    if before is not None:
                        os.fchown(fd, -1, before.st_gid)
                        os.fchmod(fd, stat.S_IMODE(before.st_mode))
                        for key in os.listxattr(source):
                            value = os.getxattr(source, key)
                            if key not in os.listxattr(fd) or os.getxattr(fd, key) != value:
                                os.setxattr(fd, key, value)
                    os.fsync(fd)
                if before is None:
                    # Use exclusive publication for first creation.
                    libc = ctypes.CDLL(None, use_errno=True)
                    if libc.renameat2(directory, os.fsencode(Path(tmp).name), directory, os.fsencode(path.name), 1):
                        error = ctypes.get_errno()
                        raise OSError(error, os.strerror(error), path)
                else:
                    if identity(path.lstat()) != identity(before):
                        sys.exit('Cloud settings changed during maintenance')
                    os.replace(tmp, path)
            finally:
                Path(tmp).unlink(missing_ok=True)
        # A retry after publication still completes the directory sync.
        os.fsync(directory)
    finally:
        os.close(directory)
finally:
    if source is not None:
        os.close(source)
PY
