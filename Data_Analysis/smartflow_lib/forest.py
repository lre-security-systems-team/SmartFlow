# -*- coding:utf-8 -*-

import config as cfg

import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest


class Forest:
    def __init__(self):
        self.__training_data = pd.DataFrame()

    def _start_isolation(self):
        """
        call __iso_mean()
        call __iso_nodes()
        """
        pass

    def __iso_mean(self):
        pass

    def __iso_nodes(self):
        pass
