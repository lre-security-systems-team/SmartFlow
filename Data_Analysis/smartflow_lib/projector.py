# -*- coding:utf-8 -*-

"""
Script displaying a sensor's data daily evolution as a graph, using matplotlib library
Return the graph as an image that can be displayed on the fly on a Flask website
"""

import io
from matplotlib.backends.backend_agg import FigureCanvasAgg
import matplotlib.pyplot as plt
from flask import Response
import numpy as np
import seaborn as sns

class Projector:
    def __init__(self, X, Y, sensor):

        # X = timestamps of the sensors' data
        self.__X = X

        # Y = sensors' data
        self.__Y = Y

        # sensor = the sensors' name as expressed on Kibana
        self.__sensor = sensor

        # Create a Figure object and its axes from matplotlib library
        self.__figure, self.__axis = plt.subplots()

        # Get the day on the timestamps, [:10] takes the 9 first characters of the string, corresponding to the day on a timestamp
        self.__day = self.__X[0][:10]

    # Modify the graph's title depending on the sensors' name
    @property
    def __axis_title(self):
        return self.__axis.set_title(self.__sensor + " sensors' data on the " + self.__day)

    # Modify the Y axis' title depending on the sensor's name
    @property
    def __y_label(self):
        return self.__axis.set_ylabel(self.__sensor + " level")

    def _displayAnalyses(self):
        # Set the style of the plot using seaborn style gallery
        sns.set(style='ticks')
        sns.despine()

        # Define the title of the graph and the title of the Y axis using axis_title and y_label functions
        self.__axis_title
        self.__y_label

        # Isolate the timetable in the timestamps, [11:-1] allows to select between the 11th and the penultimate characters on the string
        timetable = []
        for timestamp in self.__X:
            timetable.append(timestamp[11:-1])

        # Plot the graph with the timetible in ordinate, the sensor's data in abscissa
        self.__axis.plot(timetable, self.__Y, '.-', color=sns.xkcd_rgb["royal blue"], label=self.__sensor)
        
        # Set the number of ticks to display for the x axis (take the first and last ticks and every tick with the index as a mutliple of 10)
        displayed_ticks = []
        for t in range(len(self.__X)):
            if t == 0:
                displayed_ticks.append(timetable[t])
            elif t%10 == 0:
                displayed_ticks.append(timetable[t])
            elif t == len(self.__X)-1:
                displayed_ticks.append(timetable[t])
        self.__axis.set_xticks(displayed_ticks)

        # Set the font size and rotation of the x axis ticks
        plt.setp(self.__axis.get_xticklabels(), rotation=45, ha="right", rotation_mode="anchor", fontsize=8)

        # Name the X axis and add the legends on the graph
        self.__axis.set_xlabel("Timestamps of " + self.__day)
        self.__axis.legend()

        self.__figure.tight_layout()

        # Return the plot as a PNG which can be displayed on the fly by Flask
        output = io.BytesIO()
        FigureCanvasAgg(self.__figure).print_png(output)
        return Response(output.getvalue(), mimetype="image/png")




"""
import io
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from flask import Response
import numpy as np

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
        
        # Set the number of ticks for the x axis
        tick = []
        for t in range(len(self.__X)):
            if t == 0:
                tick.append(self.__X[t])
            elif t%10 == 0:
                tick.append(self.__X[t])
            elif t == len(self.__X)-1:
                tick.append(self.__X[t])
        self.__axis.set_xticks(tick)

        # Set the font size and rotation of the x axis ticks
        self.__axis.tick_params(axis='x', labelrotation=90, labelsize='small')

        # Name the X axis and add the legends on the graph
        self.__axis.set_xlabel("Timestamps")
        self.__axis.legend()

        # Return the plot as a PNG which can be displayed on the fly by Flask
        output = io.BytesIO()
        FigureCanvasAgg(self.__figure).print_png(output)
        return Response(output.getvalue(), mimetype="image/png")
"""