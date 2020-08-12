# -*- coding:utf-8 -*-

"""
Script displaying a sensor's data daily evolution as a graph, using matplotlib library
Return the graph as an image that can be displayed on the fly on a Flask website
"""

import io
from matplotlib.backends.backend_agg import FigureCanvasAgg
import matplotlib.pyplot as plt
from flask import Response
import seaborn as sns
from matplotlib.ticker import (
    MultipleLocator, FormatStrFormatter, AutoMinorLocator, StrMethodFormatter)


class Projector:
    def __init__(self, X, Y, sensor, timeframe):

        # X = timestamps of the sensors' data
        self.__X = X

        # Y = sensors' data
        self.__Y = Y

        # sensor = the sensors' name as expressed on Kibana
        self.__sensor = sensor

        # timeframe = the time frame for data display
        self.__timeframe = timeframe

        # Create a Figure object and its axes from matplotlib library
        self.__figure, self.__axis = plt.subplots()

    def _displayAnalyses(self):
        # Set the style of the plot using seaborn style gallery
        sns.set(style='ticks')
        sns.despine()

        # Define the title of the graph and the title of the Y axis using axis_title and y_label functions
        if len(self.__timeframe) == 1:  # If we display one day
            self.__axis.set_title(
                self.__sensor + " sensors' data on the " + self.__timeframe[0])
        else:  # If we display more than one day
            self.__axis.set_title(self.__sensor + " sensors' data from " +
                                  self.__timeframe[0] + " to " + self.__timeframe[-1])

        self.__axis.set_ylabel(self.__sensor + " level")

        # Isolate the timetable in the timestamps, [11:-1] allows to select between the 11th and the penultimate
        # characters on the string
        timetable = []
        for timestamp in self.__X:
            if timestamp is None:
                timetable.append('NaN')
            else:
                if len(self.__timeframe) == 1:  # If we display one day
                    timetable.append(timestamp[11:16])
                else:
                    timetable.append(timestamp[:16])

        # Plot the graph with the timetible in ordinate, the sensor's data in abscissa
        self.__axis.plot(timetable, self.__Y, '.-',
                         color=sns.xkcd_rgb["royal blue"], label=self.__sensor)

        # Set the number of ticks to display for the x axis
        # (take the first and last ticks and every tick with the index as a multiple of 10)
        displayed_ticks = []
        for t in range(len(self.__X)):
            if t == 0:
                displayed_ticks.append(timetable[t])
            elif t % 12 == 0:
                displayed_ticks.append(timetable[t])
            elif t == len(self.__X) - 1:
                displayed_ticks.append(timetable[t])
        self.__axis.set_xticks(displayed_ticks)

        # Set the font size and rotation of the x axis ticks
        plt.setp(self.__axis.get_xticklabels(), rotation=45,
                 ha="right", rotation_mode="anchor", fontsize=8)

        # Name the X axis and add the legends on the graph
        if len(self.__timeframe) == 1:  # If we display one day
            self.__axis.set_xlabel("Timestamps for " + self.__timeframe[0])
        else:  # If we display more than one day
            self.__axis.set_xlabel(
                "Timestamps for " + self.__timeframe[0] + " to " + self.__timeframe[-1])
        self.__axis.legend()

        self.__figure.tight_layout()

        # Return the plot as a PNG which can be displayed on the fly by Flask
        output = io.BytesIO()
        FigureCanvasAgg(self.__figure).print_png(output)
        return Response(output.getvalue(), mimetype="image/png")
