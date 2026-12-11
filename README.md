## trzsz-rs ( trz / tsz ) - the rust version of trzsz
makes all terminals that support local shell to support trzsz ( trz / tsz ), which similar to ( rz / sz ), and compatible with tmux.

### Receiving files from untrusted servers

Leave `DefaultDownloadPath` unset for untrusted connections. If you embed `TrzszFilter`, register a download path selector that asks the user to confirm each transfer. A configured default path becomes the selector's suggested directory.

Zmodem reception (`--zmodem`) runs the local `rz` command. Use lrzsz 0.13.0 or later, or a package that backports the fix for [CVE-2026-105840](https://security-tracker.debian.org/tracker/CVE-2026-105840).
