"""FI25–FI30: both groups live on genuine TCP, reuse process identity harness."""

from contextlib import closing
import sqlite3

import pytest

from test_live_public import PublicCluster
from scripts.verify_live_faults import Scenario, evidence


class Lab(PublicCluster):
    def identities(self,names):
        self.verify_identities()
        return {n:(self.processes[n].pid,self._identity(n),self.launch_tokens[n]) for n in names}

    def durable(self,n):
        with closing(sqlite3.connect(self.db_path(n).as_uri()+"?mode=ro",uri=True)) as db:
            return evidence(db)

    def stop(self,n):
        super().stop(n)
        self.prove_stopped(n)


@pytest.mark.parametrize("size",[3,5])
def test_fi25_fi30_real_live_faults(tmp_path,monkeypatch,size):
    monkeypatch.setenv("FTB_ENABLE_FAULTS","1")
    lab=Lab(tmp_path,size)
    try:
        lab.start_all()
        Scenario(lab).run()
    except BaseException as exc:
        exc.add_note(lab.diagnostic())
        raise
    finally:
        lab.close()
