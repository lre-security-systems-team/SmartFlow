# -*- coding:utf-8 -*-


import seaborn as sns
from io import BytesIO
from flask import Response
import matplotlib.pyplot as plt
from matplotlib.backends.backend_agg import FigureCanvasAgg
import matplotlib.dates as md

class Projector:
    """
    Class displaying a sensor's data evolution over a defined period of time as a graph, using matplotlib library
    Return the graph as an image that can be displayed on the fly on a Flask website

    Also display the anomalies related the the rules

    Parameters
    ----------
    x : Pandas Series or array-like
        timestamps of the sensors' data
    y : Pandas Series or array-like
        sensors' data
    x_anomaly : Pandas Series or array-like
        timestamps of the sensors' anomalies related to rules
    y_anomaly : Pandas Series or array-like
        sensors' anomalies related to rules
    sensor : String
        Defines which type of sensor is being analyzed
    timeframe: List or array-like
        Defines over which time period the analysis is performed
    """

    def __init__(self, x, y, x_anomaly, y_anomaly, sensor,node_nb, timeframe,label_anomaly):
        """
        :rtype: smartflow.Projector
        :type x: pandas.Series
        :type y: pandas.Series
        :type x_anomaly: pandas.Series
        :type y_anomaly: pandas.Series
        :type sensor: str
        :type timeframe: str
        """
        # x = timestamps of the sensors' data
        self.__x = x

        # y = sensors' data
        self.__y = y

        # x_anomaly = timestamps of the sensors' anomalies related to rules
        self.__x_anomaly = x_anomaly

        # y = sensors' anomalies related to rules
        self.__y_anomaly = y_anomaly

        # sensor = the sensors' name as expressed on the data server
        self.__sensor = sensor

        # node_nb = the number of the node to display
        self.__node_nb = node_nb
        # timeframe = the time frame for data display
        self.__timeframe = timeframe

        # Create a Figure object and its axes from matplotlib library
        self.__figure, self.__axis = plt.subplots()

        self.label_anomaly = label_anomaly

    def _displayAnalyses(self):
        """
        Graphs the data evolution and rule anomalies
        over the given time period.

        Returns
        ----------
        Returns an image/png displayable on a Flask app
        """
        # Set the style of the plot using seaborn style gallery
        sns.set(style='ticks')
        sns.despine()
        string_sensor='s'
        if self.__node_nb != 'all':
            string_sensor = ' n° ' + str(self.__node_nb)
        # Define the title of the graph and the title of the y axis using axis_title and y_label functions
        if len(self.__timeframe) == 1:  # If we display one day
            self.__axis.set_title(
                self.__sensor + " sensor"+ string_sensor +" data on the " + self.__timeframe[0])
            ax=plt.gca()
            xfmt = md.DateFormatter('%H:%M:%S')
            ax.xaxis.set_major_formatter(xfmt)
        else:  # If we display more than one day
            self.__axis.set_title(self.__sensor + " sensor"+ string_sensor + " data from " +
                                  self.__timeframe[0] + " to " + self.__timeframe[-1])
            ax=plt.gca()
            xfmt = md.DateFormatter('%Y-%m-%d')
            ax.xaxis.set_major_formatter(xfmt)

        self.__axis.set_ylabel(self.__sensor + " level")

        # Isolate the timetable in the timestamps,
        # [11:-1] allows to select between the 11th and the penultimate
        # characters on the string

        # Plot the graph for the data with the timetable in ordinate
        # and the sensor's data in abscissa
        self.__axis.plot(self.__x, self.__y, '.',
                         color=sns.xkcd_rgb["royal blue"], label=self.__sensor)

        # Plot the graph for the anomalies with the timetable in ordinate
        # and the sensor's data in abscissa
        self.__axis.plot(self.__x_anomaly, self.__y_anomaly, '.',
                         color=sns.xkcd_rgb["bright red"], label= self.label_anomaly + ' anomalies')

        # Set a multiple depending on the selected time period
        if len(self.__timeframe) == 7:  # Week
            multiple = 60
        elif len(self.__timeframe) == 31:  # Month
            multiple = 310
        elif len(self.__timeframe) == 92:  # Trimester
            multiple = 920
        elif len(self.__timeframe) == 183:  # Semester
            multiple = 1830
        elif len(self.__timeframe) == 365:  # Year
            multiple = 3640
        else:   # Day
            multiple = 12

        # Set the number of ticks to display for the x axis
        # Take the first and last ticks and every tick with an index as a given multiple,
        # depending on the selected timeframe
        #displayed_ticks = []
        #for t in range(len(self.__x)):
        #    if t == 0:
        #        displayed_ticks.append(self.__x[t])
        #    elif t % multiple == 0:
        #        displayed_ticks.append(self.__x[t])
        #    elif t == len(self.__x) - 1:
        #        displayed_ticks.append(self.__x[t])
        #self.__axis.set_xticks(displayed_ticks)

        # Set the font size and rotation of the x axis ticks
        plt.setp(self.__axis.get_xticklabels(), rotation=45,
                 ha="right", rotation_mode="anchor", fontsize=8)

        # Name the x axis and add the legends on the graph
        if len(self.__timeframe) == 1:  # If we display one day
            self.__axis.set_xlabel("Timestamps for " + self.__timeframe[0])
        else:  # If we display more than one day
            self.__axis.set_xlabel(
                "Timestamps for " + self.__timeframe[0] + " to " + self.__timeframe[-1])
        self.__axis.legend()

        # Set a tight layout for the plot
        #self.__figure.tight_layout()

        # Return the plot as a PNG which can be displayed on the fly by Flask
        output = BytesIO()
        try:
            FigureCanvasAgg(self.__figure).print_png(output)
            FigureCanvasAgg(self.__figure).print("current_fig")
            FigureCanvasAgg(self.__figure).clear()
        except:
            pass
        plt.clf()
        plt.close()
        return Response(output.getvalue(), mimetype="image/png")
