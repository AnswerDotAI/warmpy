import sys
from .core import _supervise, _work

if sys.argv[1] == '--worker': _work(sys.argv[2], int(sys.argv[3]), int(sys.argv[4]))
else: _supervise(sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]))
