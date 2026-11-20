#!/bin/bash
#
# Copyright (c) 2026 YOFC IOT and others
#
# This program and the accompanying materials are made
# available under the terms of the Eclipse Public License 2.0
# which is available at https://www.eclipse.org/legal/epl-2.0/
#
# SPDX-License-Identifier: EPL-2.0
#
# Contributors:
#  YOFC IOT
#

set -euo pipefail

STATUS=$1
BASE_DIR=$2
KURA_SYMLINK=$3

[ "${STATUS}" = install ] || exit 1
source "$(dirname -- "$(readlink -f -- "$0")")/sibling_registry.sh"
update_sibling_registry check cloud "${BASE_DIR}" "${KURA_SYMLINK}"

# Mutate application configuration with the application identity, never Root.
# A symlink in user/ must not redirect privileged writes to system files.
runuser -u kurad -- sh -eu -c '
    umask 077
    file=$1
    if [ -L "$file" ] || { [ -e "$file" ] && [ ! -f "$file" ]; }; then exit 1; fi
    if [ ! -e "$file" ]; then : > "$file"; fi
    [ "$(stat -c %h -- "$file")" = 1 ] || exit 1
    if grep -q "^#*kura\.have\.cloud\.connection=" "$file"; then
        sed -i "s|^#*kura\.have\.cloud\.connection=.*|kura.have.cloud.connection=true|" "$file"
    else
        rc=$?
        [ "$rc" = 1 ] || exit "$rc"
        # End both the last physical line and any Java properties continuation.
        if [ -s "$file" ]; then printf "\n\n" >> "$file"; fi
        printf "%s\n" "kura.have.cloud.connection=true" >> "$file"
    fi
' sh "${BASE_DIR}/${KURA_SYMLINK}/user/kura_custom.properties"

update_sibling_registry install cloud "${BASE_DIR}" "${KURA_SYMLINK}"

echo "Kura cloud addon install completed."
