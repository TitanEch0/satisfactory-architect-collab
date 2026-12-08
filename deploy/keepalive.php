<?php
// Plesk scheduled task (type "PHP script", every minute): "Run a command" tasks run chrooted without Node.js,
// PHP tasks do not – so this only hands over to keepalive.sh.
exec('/bin/sh ' . escapeshellarg(__DIR__ . '/keepalive.sh') . ' 2>&1', $out, $code);
if ($code !== 0) {
    fwrite(STDERR, "keepalive.sh failed ($code): " . implode("\n", $out) . "\n");
    exit(1);
}
