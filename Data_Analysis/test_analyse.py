# -*- coding:utf-8 -*-

"""
Script de test unitaire des différents autres scripts du traitement de données SmartFlow
Répartition des différents tests sous formes de classes 
Utilisation de la librairie Pytest

Pour lancer les tests :
écrire dans le panneau de commande  python -m pytest
"""

import pytest
import numpy as np
from matplotlib.figure import Figure
import flask

# Import des différents scripts à tester
#import app
#import analyser as analyse
import smartflow.collector as collector
import smartflow.projector as projector
#import smartflow.forest as forest

"""Nom de chaques capteurs sur Kibana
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

    @classmethod
    def setup_class(cls):
        cls.col = collector.Collector("temperature")
        cls.dic = cls.col.get_data()

    def test_len_dic(self):
        assert len(self.dic) == 2

    def test_len_value(self):
        assert len(self.dic['value']) == 288

    def test_return_type(self):
        assert type(self.dic) is dict

    def test_value_type(self):
        assert type(self.dic['value'][0]) is float


class TestProjector:

    @classmethod
    def setup_class(cls):
        # Pas besoin d'avoir les données Ibat pour le test
        cls.X = np.linspace(0, 287)
        cls.Y = np.sin(cls.X)
        cls.proj = projector.Projector(cls.X, cls.Y, "temperature")

    def test_title(self):
        self.proj.axis_title
        assert self.proj.axis.get_title() == "Données des capteurs de tempétature"

    def test_y_label(self):
        self.proj.y_label
        assert self.proj.axis.get_ylabel() == "Température"

    def test_return_type(self):
        img = self.proj._displayAnalyses()
        assert type(img) is flask.wrappers.Response


"""
class TestForest:
    pass
"""
