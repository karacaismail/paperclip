#!/bin/sh
# Run an already installed Paperclip release through the launcher's npx interface.
set -eu

fail() {
  printf 'local-release-npx: %s\n' "$1" >&2
  exit 1
}

if [ "$#" -ne 4 ] || [ "$1" != "-y" ] || [ "$2" != "--prefer-offline" ] || [ "$4" != "run" ]; then
  fail 'expected -y --prefer-offline paperclipai@<version> run'
fi
case "$3" in
  paperclipai@[0-9]*) version=${3#paperclipai@} ;;
  *) fail 'expected a versioned paperclipai package' ;;
esac

case "$0" in
  */*) launcher_dir=${0%/*} ;;
  *) launcher_dir=. ;;
esac
launcher_dir=$(CDPATH= cd -P -- "$launcher_dir" && pwd) || fail 'cannot locate the release directory'
package_dir=$launcher_dir/node_modules/paperclipai
manifest=$package_dir/package.json
entry=$package_dir/dist/index.js
[ -f "$manifest" ] && [ -r "$manifest" ] && [ -f "$entry" ] && [ -r "$entry" ] ||
  fail 'the local paperclipai package is incomplete'

node=${PAPERCLIP_NODE:-node}
if ! "$node" -e '
  const { readFileSync } = require("node:fs");
  const [manifest, version] = process.argv.slice(1);
  const pkg = JSON.parse(readFileSync(manifest, "utf8"));
  if (pkg?.name !== "paperclipai" || pkg.version !== version) process.exitCode = 1;
' "$manifest" "$version" >/dev/null 2>&1; then
  fail 'cannot verify that the local paperclipai package matches the requested version'
fi

exec "$node" "$entry" run
