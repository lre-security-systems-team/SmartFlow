# -*- coding:utf-8 -*-

"""
Script displaying a sensor's data daily evolution as a graph, using matplotlib library
Return the graph as an image that can be displayed on the fly on a Flask website
"""

import io
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from flask import Response


class Projector:
    def __init__(self, X, Y, sensor):

        # X = timestamps of the sensors' data
        self.__X = X

        # Y = sensors' data
        self.__Y = Y

        # sensor = the sensors' name as expressed on Kibana
        self.__sensor = sensor

        # Create a Figure object and its axes from matplotlib library
        self.__figure = Figure()
        self.__axis = self.__figure.add_subplot()

    # Modify the graph's title depending on the sensors' name
    @property
    def __axis_title(self):
        return self.__axis.set_title(self.__sensor + " sensors' data")

    # Modify the Y axis' title depending on the sensor's name
    @property
    def __y_label(self):
        return self.__axis.set_ylabel(self.__sensor + " level")

    def _displayAnalyses(self):

        # Define the title of the graph and the title of the Y axis using axis_title and y_label functions
        self.__axis_title
        self.__y_label

        # Plot the graph with a scatter plot
        self.__axis.plot(self.__X, self.__Y, "ob-", label=self.__sensor)

        # Name the X axis and add the legends on the graph
        self.__axis.set_xlabel("Timestamps")
        self.__axis.legend()

        # Return the plot as a PNG which can be displayed on the fly by Flask
        output = io.BytesIO()
        FigureCanvasAgg(self.__figure).print_png(output)
        return Response(output.getvalue(), mimetype="image/png")
