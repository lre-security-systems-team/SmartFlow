# -*- coding:utf-8 -*-

"""
Script for unit tests for the different other scripts of SmartFlow's data analysis, using the Pytest library
The test are distributed in different classes, depending of the script they are testing

To launch the tests:
    1) Write in the terminal: python -m pytest
    2) To display more detailed tests (for example, display the print() fonction), Write: python -m pytest -s   
"""

# Import of the different needed library
import pytest
import numpy as np
from matplotlib.figure import Figure
import flask

# Import of the different scripts that need to be tested
#import app
#import analyser as analyse
import smartflow.collector as collector
import smartflow.projector as projector
#import smartflow.forest as forest

"""Name of each captor in Kibana
    captor = "temperature"
    captor = "humidity"
    captor = "light"
    captor = "pir"
    captor = "sound"
"""


class TestApp:
    pass


class TestAnalyser:
    pass


class TestCollector:

    # Initialise the methods for the class TestCollector
    def setup_method(self):
        self.col = collector.Collector("temperature")
        self.dic = self.col.get_data()

    def test_len_dic(self):
        assert len(self.dic) == 2

    def test_len_value(self):
        assert len(self.dic['value']) == 288

    def test_return_type(self):
        assert type(self.dic) is dict

    def test_value_type(self):
        assert type(self.dic['value'][0]) is float

    def test_col_wrong_captor(self):
        col = collector.Collector("wrong_cap")
        dic = col.get_data()
        with pytest.raises(AssertionError):
            assert type(dic['value'][0]) is float

    def test_col_change_cap(self):
        col2 = collector.Collector("pir")
        dic2 = col2.get_data()

        mean_col = np.mean(np.asarray(self.dic['value']))
        mean_col2 = np.mean(np.asarray(dic2['value']))

        #assert mean_col != mean_col2
        assert False    


class TestProjector:

    def setup_method(self):
        # The data from the captors are not needed for projector.py's tests
        self.X = np.linspace(0, 287)
        self.Y = np.sin(self.X)
        self.proj = projector.Projector(self.X, self.Y, "temperature")

    def test_title(self):
        self.proj.axis_title
        assert self.proj.axis.get_title() == "Temperature sensors' data"

    def test_y_label(self):
        self.proj.y_label
        assert self.proj.axis.get_ylabel() == "Temperature"

    def test_return_type(self):
        img = self.proj._displayAnalyses()
        assert type(img) is flask.wrappers.Response

    def test_proj_change_cap(self):
        self.proj.captor = "pir"
        self.proj.axis_title
        self.proj.y_label
        assert self.proj.axis.get_title(
        ) == "Presence sensors' data" and self.proj.axis.get_ylabel() == "Presence"

    def test_proj_wrong_cap(self):
        self.proj.captor = "wrong_cap"
        with pytest.raises(AttributeError):
            self.proj.axis_title
            self.proj.y_label


"""
class TestForest:
    pass
"""
