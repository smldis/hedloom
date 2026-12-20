"""Fresh child process that installs the Linux owner binding before exec."""

import ctypes
import os
import signal
import sys


def main():
    owner, ack = map(int, sys.argv[1:3])
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:  # PR_SET_PDEATHSIG
            raise OSError(ctypes.get_errno(), "PR_SET_PDEATHSIG")
        # Death before prctl is not signalled retroactively.
        if os.getppid() != owner:
            raise RuntimeError("submitter exited before binding")
        os.set_inheritable(ack, False)
        os.write(ack, b"bound\n")
        os.execv(sys.argv[3], sys.argv[3:])
    except (OSError, AttributeError, RuntimeError) as error:
        os.write(ack, f"{error}\n".encode()[:1024])
        return 127


if __name__ == "__main__":
    sys.exit(main())
