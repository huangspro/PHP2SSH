
<?php
/**
 * WORKFLOW:
 * 1. Receive command through HTTP POST or CLI.
 * 2. Validate command.
 * 3. Save command to data/command.txt.
 * 4. Set data/state.txt to "1".
 * 5. Wait for TCP server to process the command.
 * 6. When state.txt becomes "2":
 *      - Read data/ssh_output.txt.
 *      - Return its contents.
 *      - Clear ssh_output.txt.
 *      - Reset state.txt to "0".
 * 7. Timeout after 30 seconds.
 */

// Prevent accidental output before HTTP headers.
ob_start();

// File paths
$dataDir     = __DIR__ . '/data';
$commandFile = $dataDir . '/command.txt';
$stateFile   = $dataDir . '/state.txt';
$outputFile  = $dataDir . '/ssh_output.txt';

// Determine execution mode
$isCLI = (PHP_SAPI === 'cli');

// Receive command
if ($isCLI) {
    $command = $argv[1] ?? '';
} else {
    $command = $_POST['command'] ?? '';
}

// Response helper
function respond($message, $status = 200)
{
    global $isCLI;

    if (!$isCLI) {
        // Remove any buffered output before sending headers.
        ob_clean();

        http_response_code($status);
        header('Content-Type: text/plain; charset=utf-8');
    }

    echo $message;
    exit;
}

// Validate command
if (!is_string($command) || trim($command) === '') {
    respond("Error: Command cannot be empty.", 400);
}

// Validate data directory
if (!is_dir($dataDir)) {
    respond("Error: Data directory does not exist.", 500);
}

// Prevent overlapping requests from corrupting shared state.
$lockFile = $dataDir . '/receiver.lock';
$lockHandle = fopen($lockFile, 'c');

if ($lockHandle === false || !flock($lockHandle, LOCK_EX | LOCK_NB)) {
    respond("Error: Another command is currently running.", 409);
}

// Save command
if (file_put_contents($commandFile, $command . PHP_EOL, LOCK_EX) === false) {
    respond("Error: Unable to save command.", 500);
}

// Clear previous SSH output
if (file_put_contents($outputFile, '') === false) {
    respond("Error: Unable to clear previous SSH output.", 500);
}

// Set state to 1 to trigger TCP server
if (file_put_contents($stateFile, '1', LOCK_EX) === false) {
    respond("Error: Unable to update state.txt.", 500);
}

// Set execution timeout
set_time_limit(35);

$timeout = 30;
$startTime = microtime(true);

// Monitor TCP server response
while (true) {

    clearstatcache(true, $stateFile);

    $state = @file_get_contents($stateFile);

    if ($state !== false && trim($state) === '2') {

        // Read SSH output
        $output = @file_get_contents($outputFile);

        if ($output === false) {
            $output = "Error: Unable to read ssh_output.txt.";
        }

        // Clear output file
        file_put_contents($outputFile, '');

        // Reset state
        file_put_contents($stateFile, '0');

        // Release lock
        flock($lockHandle, LOCK_UN);
        fclose($lockHandle);

        respond($output);
    }

    // Check timeout
    if ((microtime(true) - $startTime) >= $timeout) {

        // Reset state
        file_put_contents($stateFile, '0');

        // Release lock
        flock($lockHandle, LOCK_UN);
        fclose($lockHandle);

        respond(
            "Error: TCP server response timeout (30 seconds).",
                504
        );
    }

    // Wait 200 milliseconds
    usleep(200000);
}
