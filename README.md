## Running the Project

Run the following command in the project folder:

```bash
python -B main.py
```

This starts the VoIP forwarder, telephone switch, interoperation proxy, and all demo users in one terminal.

## Manual testing steps

The program starts in `main` mode. To switch to a VoIP user, enter:

```text
use voip <name>
```

For example:

```text
use voip alice
```

To switch to a telephone endpoint, enter:

```text
use tel <number>
```

For example:

```text
use tel 1001
```

To return to the main console, enter:

```text
back
```

The commands `users` and `overlay` show the available overlay members, address mappings, and supported cross-network routes.

To test VoIP-to-telephone communication:

```text
use voip alice
invite 1001@pstn.local
back
use tel 1001
answer latest
text latest hello from 1001
back
use voip alice
text latest hello from alice
bye latest
```

To test telephone-to-VoIP communication:

```text
use tel 1002
call 2002
back
use voip bob
accept latest
text latest hi from bob
back
use tel 1002
text latest hi from 1002
hangup latest
```

To test error handling, invalid destinations can also be entered:

```text
use voip alice
invite 9999@pstn.local
```

or

```text
use tel 1001
call 2999
```

These cases should return an error instead of failing silently.

## Automated testing

The project also includes an automated test suite:

```bash
python -u -B network_test_suite.py
```

This script starts the VoIP forwarder, telephone switch, interoperation proxy, and test endpoints automatically, then runs several checks step by step.

First, it tests reachability in both directions. One test flow starts from the VoIP side, where a VoIP user calls a telephone endpoint through the proxy. Another test flow starts from the telephone side, where a telephone endpoint calls a VoIP user through the proxy. In both cases, the script checks that the session can be established and that text messages can be delivered across the two networks.

Second, it tests session management. During each call, the script checks that the proxy creates a compound session, updates the session state when the call is ringing or connected, and removes the session correctly after `bye` or `release`.

Third, it tests performance. The script runs several successful call flows and records the setup latency and one-way text delivery latency in both directions. At the end, it prints the average, minimum, and maximum values for these measurements.

Finally, it tests recovery. One recovery test stops the proxy to simulate a cross-network failure, confirms that routing fails during the outage, then restarts the proxy and checks that new calls work again. Another recovery test simulates a telephone-side link or member failure, waits for timeout cleanup, reconnects the endpoint, and verifies that a new cross-network session can still be created after recovery.
