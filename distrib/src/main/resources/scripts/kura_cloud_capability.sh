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
import fcntl
import hashlib
import os
from pathlib import Path
import stat
import sys

path = Path('/opt/eclipse/kura/user/kura_custom.properties')
enabled = sys.argv[1] == 'true'
flag = b'kura.have.cloud.connection='
line = flag + (b'true\n' if enabled else b'false\n')
known = (flag + b'true\n', flag + b'false\n')

def identity(info):
    return (info.st_dev, info.st_ino, info.st_ctime_ns, info.st_size, info.st_nlink)

try:
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
except FileNotFoundError:
    if not enabled:
        sys.exit(0)
    raise
# Direct addon maintenance and dpkg must not operate on the same stage concurrently.
fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
try:
    source = os.open(path.name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=directory)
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
    try:
        if before is not None and identity(path.lstat()) != identity(before):
            sys.exit('Cloud settings changed during maintenance')
        if updated != raw:
            # Bind the name to this source generation and the complete requested bytes.
            # A killed worker can leave any prefix, including an empty or fully synced file.
            generation = (before.st_ino, before.st_ctime_ns) if before is not None else None
            digest = hashlib.sha256(repr(generation).encode('ascii') + b'\0' + updated).hexdigest()
            tmp = '.kura-cloud-option-' + digest + '.pending'
            fd = os.open(tmp, os.O_CREAT | os.O_RDWR | os.O_NONBLOCK | os.O_NOFOLLOW, 0o600, dir_fd=directory)
            with os.fdopen(fd, 'r+b') as dest:
                staged = os.fstat(fd)
                if (not stat.S_ISREG(staged.st_mode) or staged.st_uid != os.geteuid()
                        or staged.st_nlink != 1 or staged.st_size > len(updated)):
                    sys.exit('Unexpected Cloud settings stage; retained for inspection')
                written = dest.read()
                if not updated.startswith(written):
                    sys.exit('Cloud settings stage differs from this update; retained for inspection')
                dest.write(updated[len(written):])
                dest.flush()
                if before is not None:
                    if staged.st_gid != before.st_gid:
                        os.fchown(fd, -1, before.st_gid)
                    if stat.S_IMODE(os.fstat(fd).st_mode) != stat.S_IMODE(before.st_mode):
                        os.fchmod(fd, stat.S_IMODE(before.st_mode))
                    for key in os.listxattr(source):
                        value = os.getxattr(source, key)
                        if key not in os.listxattr(fd) or os.getxattr(fd, key) != value:
                            os.setxattr(fd, key, value)
                os.fsync(fd)
                if not os.path.samestat(os.stat(path.parent), os.fstat(directory)):
                    sys.exit('Cloud settings directory changed during maintenance')
                if identity(os.stat(tmp, dir_fd=directory, follow_symlinks=False)) != identity(os.fstat(fd)):
                    sys.exit('Cloud settings stage changed during maintenance')
                if before is None:
                    libc = ctypes.CDLL(None, use_errno=True)
                    if libc.renameat2(directory, os.fsencode(tmp), directory, os.fsencode(path.name), 1):
                        error = ctypes.get_errno()
                        raise OSError(error, os.strerror(error), path)
                else:
                    if identity(path.lstat()) != identity(before):
                        sys.exit('Cloud settings changed during maintenance')
                    os.replace(tmp, path.name, src_dir_fd=directory, dst_dir_fd=directory)
        # A retry after publication still completes the directory sync.
        os.fsync(directory)
    finally:
        os.close(directory)
finally:
    if source is not None:
        os.close(source)
PY
