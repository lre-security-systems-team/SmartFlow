# -*- coding:utf-8 -*-

import io
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from flask import Response


class Projector:
    def __init__(self, X, Y, captor): #rajouter un argument rules
        #X = donnée du temps sur dataframe df_T
        self.X = X
        
        #Y = donnée du capteur sur dataframe df_T
        self.Y = Y
        
        #captor = le nom du capteur à afficher
        self.captor = captor
        #self.rule = rules

   
    def _displayAnalyses(self):

        fig = Figure()
        axis = fig.add_subplot()
        
        axis.set_title("Données capteurs")
        axis.plot(self.X, self.Y, "ob-", label = self.captor)
        axis.set_xlabel("Time")
        axis.set_ylabel(self.captor)
        axis.legend()

        output = io.BytesIO()
        FigureCanvasAgg(fig).print_png(output)

        return Response(output.getvalue(), mimetype="image/png")