<?php
/*
 * TCP SERVER WORKFLOW:
 *
 * 1. Create a TCP server and listen on 0.0.0.0:45267.
 *
 * 2. Once connected, continuously monitor:
 *
 *    A. state.txt:
 *       - If content is "1":
 *           a. Read the command from command.txt.
 *           b. Send the command to the connected TCP client,
 *              followed by a newline character.
 *           c. If sending succeeds:
 *                - Clear command.txt.
 *                - Reset state.txt to "0".
 *
 *       - If content is "0":
 *           Do nothing.
 *
 *       - If content is "2":
 *           Indicates that TCP client output has been received
 *           and saved to ssh_output.txt.
 *
 *    B. TCP client messages:
 *       - Read incoming TCP data.
 *       - Buffer incoming data until a newline is received.
 *       - Process each complete message.
 *       - Print received messages to the console.
 *       - Save each received message to data/ssh_output.txt.
 *       - Set state.txt to "2" after successfully saving output.
 *       - If the received message is "exit":
 *           Stop the server loop.
 */
$host = "0.0.0.0";
$port = 45267;

$stateFile = __DIR__ . "/data/state.txt";
$commandFile = __DIR__ . "/data/command.txt";

// Create the TCP server socket
$server = stream_socket_server(
    "tcp://{$host}:{$port}",
    $errno,
    $errstr
);

if (!$server) {
    die("Server creation failed: $errstr ($errno)\n");
}

echo "TCP server started successfully\n";
echo "Listening on {$host}:{$port}\n";

// Wait for a client connection
$client = stream_socket_accept($server, -1);

if (!$client) {
    die("Failed to accept client connection\n");
}

echo "Client connected\n";

// Set client socket to non-blocking mode
stream_set_blocking($client, false);

$running = true;
$buffer = "";

while ($running) {

    // Monitor client socket
    $read = [$client];
    $write = null;
    $except = null;

    $result = stream_select(
        $read,
        $write,
        $except,
        0,
        200000
    );

    if ($result === false) {
        echo "Socket selection failed\n";
        break;
    }

    // ---------------------------------
    // 1. Check state.txt
    // ---------------------------------

    if (file_exists($stateFile)) {

        $state = trim(file_get_contents($stateFile));

        if ($state === "1") {

            echo "Command triggered\n";

            // Read command.txt
            if (file_exists($commandFile)) {

                $command = file_get_contents($commandFile);

                if ($command !== false && $command !== "") {

                    // Prepare outgoing message
                    $outgoing = rtrim($command, "\r\n") . "\n";

                    // Send command to TCP client
                    $offset = 0;
                    $length = strlen($outgoing);

                    while ($offset < $length) {

                        $written = fwrite(
                            $client,
                            substr($outgoing, $offset)
                        );

                        if ($written === false || $written === 0) {
                            echo "Failed to send command\n";
                            break;
                        }

                        $offset += $written;
                    }

                    fflush($client);

                    if ($offset === $length) {
                        echo "Sent command: " . trim($command) . "\n";

                        // Clear command.txt
                        file_put_contents($commandFile, "");

                        // Reset state.txt
                        file_put_contents($stateFile, "0");

                        echo "state.txt reset to 0\n";
                        echo "command.txt cleared\n";
                    }
                } else {

                    // No command available
                    file_put_contents($stateFile, "0");

                    echo "Empty command. State reset to 0\n";
                }
            }
        }
    }


    // ---------------------------------
    // 2. Handle incoming TCP messages
    // ---------------------------------

    foreach ($read as $stream) {

        if ($stream === $client) {

            $data = fread($client, 8192);

            if ($data === false) {
                echo "Socket read error\n";
                $running = false;
                break;
            }

            // Check client disconnection
            if ($data === "" && feof($client)) {
                echo "Client disconnected\n";
                $running = false;
                break;
            }

            $buffer .= $data;

            // Process complete messages
            while (($pos = strpos($buffer, "\n")) !== false) {

                $msg = substr($buffer, 0, $pos);
                $buffer = substr($buffer, $pos + 1);

                $msg = rtrim($msg, "\r");

                echo "Client: {$msg}\n";

                // Save received output to ssh_output.txt
                $outputFile = __DIR__ . "/data/ssh_output.txt";

                if (file_put_contents($outputFile, $msg . "\n") !== false) {

                    // Set state.txt to 2
                    file_put_contents($stateFile, "2");

                    echo "SSH output saved successfully\n";
                    echo "state.txt updated to 2\n";

                } else {
                    echo "Failed to save SSH output\n";
                }

                // Handle exit command
                if ($msg === "exit") {
                    echo "Client requested to exit\n";
                    $running = false;
                    break;
                }
            }
        }
    }

}

// Close resources
fclose($client);
fclose($server);

echo "Server stopped\n";

?>
