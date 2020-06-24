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
        #X = donnée du temps sur dataframe df_T
        self.X = X
        
        #Y = donnée du capteur sur dataframe df_T
        self.Y = Y
        
        #captor = le nom du capteur à afficher
        self.captor = captor

   
    def _displayAnalyses(self):

        #Créer une figure et ses axes avec matplotlib
        fig = Figure()
        axis = fig.add_subplot()
        
        #Modifie le titre du graphique et le label de l'axe Y en fonction du capteur en argument
        if self.captor == 'temperature':
            axis.set_title("Données des capteurs de tempétature")
            axis.set_ylabel("Température")
        elif self.captor == 'humidity':
            axis.set_title("Données des capteurs d'humidité")
            axis.set_ylabel("Humidité")
        elif self.captor == 'light':
            axis.set_title("Données des capteurs de luminosité")
            axis.set_ylabel("Niveau lumineux")
        elif self.captor == 'sound':
            axis.set_title("Données des capteurs sonore")
            axis.set_ylabel("Niveau sonore")
        else:   #captor == 'pir'
            axis.set_title("Données des capteurs de présence")
            axis.set_ylabel("Présence")

        #Trace le graphique avec un nuage de points reliés
        axis.plot(self.X, self.Y, "ob-", label = self.captor)

        #Nome l'axe X et ajoute les légendes sur le graphique
        axis.set_xlabel("Time")
        axis.legend()

        #Retourne le graphique en image PNG que Flask va afficher à la volée
        output = io.BytesIO()
        FigureCanvasAgg(fig).print_png(output)
        return Response(output.getvalue(), mimetype="image/png")