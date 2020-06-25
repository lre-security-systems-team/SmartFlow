# -*- coding:utf-8 -*-

"""
Script pour afficher l'évolution des données d'un capteur sous forme de graphique
Utilisation de la librairie matplotlib
Renvoie le graphique en image pouvant être affiché à la volée sur un site Flask
"""

import io
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from flask import Response


class Projector:
    def __init__(self, X, Y, captor):
        # X = donnée du temps sur dataframe df_T
        self.X = X

        # Y = donnée du capteur sur dataframe df_T
        self.Y = Y

        # captor = le nom du capteur à afficher
        self.captor = captor

        # Créer une figure et ses axes avec matplotlib
        self.figure = Figure()
        self.axis = self.figure.add_subplot()

    # Modifie le titre du graphique en fonction du capteur en argument
    @property
    def axis_title(self):
        if self.captor == 'temperature':
            return self.axis.set_title("Données des capteurs de tempétature")
        elif self.captor == 'humidity':
            return self.axis.set_title("Données des capteurs d'humidité")
        elif self.captor == 'light':
            return self.axis.set_title("Données des capteurs de luminosité")
        elif self.captor == 'sound':
            return self.axis.set_title("Données des capteurs sonore")
        elif self.captor == 'pir':
            return self.axis.set_title("Données des capteurs de présence")
        else:
            raise AttributeError

    # Modifie le label de l'axe Y en fonction du capteur en argument
    @property
    def y_label(self):
        if self.captor == 'temperature':
            return self.axis.set_ylabel("Température")
        elif self.captor == 'humidity':
            return self.axis.set_ylabel("Humidité")
        elif self.captor == 'light':
            return self.axis.set_ylabel("Niveau lumineux")
        elif self.captor == 'sound':
            return self.axis.set_ylabel("Niveau sonore")
        elif self.captor == 'pir':
            return self.axis.set_ylabel("Présence")
        else:
            raise AttributeError

    def _displayAnalyses(self):

        # Défini le titre du graphique et le nom de l'axe Y grâce aux fonctions axis_title et y_label
        self.axis_title
        self.y_label

        # Trace le graphique avec un nuage de points reliés
        self.axis.plot(self.X, self.Y, "ob-", label=self.captor)

        # Nome l'axe X et ajoute les légendes sur le graphique
        self.axis.set_xlabel("Temps")
        self.axis.legend()

        # Retourne le graphique en image PNG que Flask va afficher à la volée
        output = io.BytesIO()
        FigureCanvasAgg(self.figure).print_png(output)
        return Response(output.getvalue(), mimetype="image/png")
