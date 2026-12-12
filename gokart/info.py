from __future__ import annotations

from typing import Any

import luigi

from gokart.task import TaskOnKart


class tree_info(TaskOnKart[Any]):
    mode: luigi.StrParameter = luigi.StrParameter(default='', description='This must be in ["simple", "all"].')
    output_path: luigi.StrParameter = luigi.StrParameter(default='tree.txt', description='Output file path.')

    def output(self):
        return self.make_target(self.output_path, use_unique_id=False)
