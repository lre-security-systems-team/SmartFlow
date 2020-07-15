# -*- coding:utf-8 -*-

"""
Script displaying a sensor's data daily evolution as a graph, using matplotlib library
Return the graph as an image that can be displayed on the fly on a Flask website
"""

import io
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from flask import Response


class Projector():
    def __init__(self, X, Y, sensor):

        # X = time data on the df_C DataFrame (from analyser.py)
        self.X = X

        # Y = sensor's values on the df_C DataFrame (from analyser.py)
        self.Y = Y

        # sensor = the sensor's name as expressed on Kibana
        self.sensor = sensor

        # Create a Figure object and its axes from matplotlib library
        self.figure = Figure()
        self.axis = self.figure.add_subplot()

    # Modify the graph's title depending on the sensor's name
    @property
    def _axis_title(self):
        if self.sensor == 'temperature':
            return self.axis.set_title("Temperature sensors' data")
        elif self.sensor == 'humidity':
            return self.axis.set_title("Humidity sensors' data")
        elif self.sensor == 'light':
            return self.axis.set_title("Light sensors' data")
        elif self.sensor == 'sound':
            return self.axis.set_title("Sound sensors' data")
        elif self.sensor == 'pir':
            return self.axis.set_title("Presence sensors' data")
        else:   # Raise an AttributeError if an unvalid captor is in argument
            raise AttributeError

    # Modify the Y axis' title depending on the sensor's name
    @property
    def _y_label(self):
        if self.sensor == 'temperature':
            return self.axis.set_ylabel("Temperature")
        elif self.sensor == 'humidity':
            return self.axis.set_ylabel("Humidity")
        elif self.sensor == 'light':
            return self.axis.set_ylabel("Light level")
        elif self.sensor == 'sound':
            return self.axis.set_ylabel("Sound level")
        elif self.sensor == 'pir':
            return self.axis.set_ylabel("Presence")
        else:   # Raise an AttributeError if an unvalid captor is in argument
            raise AttributeError

    def _displayAnalyses(self):

        # Define the title of the graph and the title of the Y axis using axis_title and y_label functions
        self.axis_title
        self.y_label

        # Plot the graph with a scatter plot
        self.axis.plot(self.X, self.Y, "ob-", label=self.sensor)

        # Name the X axis and add the legends on the graph
        self.axis.set_xlabel("Time")
        self.axis.legend()

        # Return the plot as a PNG which can be displayed on the fly by Flask
        output = io.BytesIO()
        FigureCanvasAgg(self.figure).print_png(output)
        return Response(output.getvalue(), mimetype="image/png")
