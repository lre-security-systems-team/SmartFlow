# -*- coding:utf-8 -*-

"""
Script de test unitaire des différents autres scripts du traitement de données SmartFlow
Répartition des différents tests sous formes de classes 
Utilisation de la librairie Pytest

Pour lancer les tests :
écrire dans le panneau de commande  python -m pytest
python -m pytest -s     pour afficher des print()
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

    # Initialise les méthodes de test de la classe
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

        assert mean_col != mean_col2


class TestProjector:

    def setup_method(self):
        # Pas besoin d'avoir les données Ibat pour le test
        self.X = np.linspace(0, 287)
        self.Y = np.sin(self.X)
        self.proj = projector.Projector(self.X, self.Y, "temperature")

    def test_title(self):
        self.proj.axis_title
        assert self.proj.axis.get_title() == "Données des capteurs de tempétature"

    def test_y_label(self):
        self.proj.y_label
        assert self.proj.axis.get_ylabel() == "Température"

    def test_return_type(self):
        img = self.proj._displayAnalyses()
        assert type(img) is flask.wrappers.Response

    def test_proj_change_cap(self):
        self.proj.captor = "pir"
        self.proj.axis_title
        self.proj.y_label
        assert self.proj.axis.get_title(
        ) == "Données des capteurs de présence" and self.proj.axis.get_ylabel() == "Présence"

    def test_proj_wrong_cap(self):
        self.proj.captor = "wrong_cap"
        with pytest.raises(AttributeError):
            self.proj.axis_title
            self.proj.y_label


"""
class TestForest:
    pass
"""
