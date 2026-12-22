#!/usr/bin/env python3
"""M1-38: take one earlier fix out of the source tree, to see whether PointInstallStormIT finds the fault.

Usage, in a copy of the repository: install_storm_mutant.py none|m1-32|m1-35|m1-36|m1-37
"""
import sys

POINT = 'server/src/main/java/io/github/hisardb/point/'
RATIS = 'ratis-patch/src/main/java/org/apache/ratis/server/impl/RaftServerImpl.java'
MUTANTS = {
    'none': [],
    # The follower never repeats the notification that lets Ratis consume its answer.
    'm1-32': [(POINT + 'FollowerInstall.java',
               '        if (reminder != null && reminder.isAlive()) {\n', '        if (reminder == null) {\n')],
    # The install asks for a base at the end of the follower's own log.
    'm1-35': [(POINT + 'FollowerInstall.java',
               'long need = Math.max(needIndex, machine.getLastAppliedTermIndex().getIndex());',
               'long need = Math.max(needIndex, machine.logEnd());'),
              (POINT + 'RatisPointStateMachine.java',
               '    boolean logContradicts(TermIndex base) throws IOException {\n',
               '    long logEnd() throws IOException {\n'
               '        var last = getServer().getNow(null).getDivision(getGroupId()).getRaftLog()'
               '.getLastEntryTermIndex();\n'
               '        return last == null ? -1 : last.getIndex();\n    }\n\n'
               '    boolean logContradicts(TermIndex base) throws IOException {\n')],
    # A queued write is not checked again.
    'm1-36': [(RATIS, '      if (entry.getIndex() > settled) {\n', '      if (entry.getIndex() > Long.MIN_VALUE) {\n')],
    # The next attempt does not wait for a running reload.
    'm1-37': [(POINT + 'FollowerInstall.java', 'if (machine.awaitReloaded(() -> termMoved(attempt))) {',
               'if (machine.awaitReloaded(() -> true) || true) {')],
}
for path, old, new in MUTANTS[sys.argv[1]]:
    with open(path) as source:
        text = source.read()
    if text.count(old) != 1:
        sys.exit(f'{path}: expected one occurrence, found {text.count(old)}: {old}')
    with open(path, 'w') as target:
        target.write(text.replace(old, new))
print('mutant', sys.argv[1])
