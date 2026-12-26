package compute

import (
	"strings"

	"satchel/internal/proof"
)

// What a rented machine finds in its environment.
const (
	EnvBinURL   = "SATCHEL_BIN_URL" // a credential
	EnvAuthKey  = "TS_AUTHKEY"      // a credential
	EnvSession  = "SATCHEL_SESSION"
	EnvHostname = "SATCHEL_HOSTNAME"
)

// AllowedEnv is all that may be sent to the owner of a machine.
var AllowedEnv = []string{EnvBinURL, EnvAuthKey, EnvSession, EnvHostname, proof.Env}

// StartScript is the script a rented machine runs to start the satchel agent. sum is
// the SHA-256, in hex, of the only binary that it may run.
func StartScript(sum string) string {
	return strings.Replace(startScript, "SUM", sum, 1)
}

// The base image may have none of the tools but python. What they print is
// thrown away, as it can hold the link, which is a credential. The binary is
// checked before it is run: every machine rented before had the key to the
// bucket it comes from.
const startScript = `bin=/opt/satchel/satchel
mkdir -p /opt/satchel
py=python3
command -v $py >/dev/null 2>&1 || py=python
get() {
  if command -v curl; then curl -fsSL "$SATCHEL_BIN_URL" -o "$1"
  elif command -v wget; then wget -q -O "$1" "$SATCHEL_BIN_URL"
  else
    $py -c 'import os, sys
try:
    from urllib.request import urlopen
except ImportError:
    from urllib2 import urlopen
open(sys.argv[1], "wb").write(urlopen(os.environ["SATCHEL_BIN_URL"]).read())' "$1"
  fi
} >/dev/null 2>&1
right() {
  if command -v sha256sum; then sum=$(sha256sum <"$1")
  else sum=$($py -c 'import hashlib, sys
print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$1")
  fi
  [ "${sum%% *}" = "SUM" ]
} >/dev/null 2>&1
# A restarted machine has the binary, and its link may have expired.
if ! right $bin; then
  n=0
  until get $bin.part && right $bin.part; do
    n=$((n+1))
    [ $n -ge 5 ] && break
    sleep 5
  done
  [ $n -lt 5 ] && mv $bin.part $bin
fi
if ! right $bin; then
  echo "satchel: could not download the home machine's satchel binary (its checksum has to match), so the agent was not started" >>/var/log/satchel.log
elif chmod +x $bin && $bin --help >/dev/null 2>&1; then
  nohup $bin agent serve >/var/log/satchel.log 2>&1 &
else
  echo "satchel: the satchel binary does not run here, so the agent was not started" >>/var/log/satchel.log
fi
`
