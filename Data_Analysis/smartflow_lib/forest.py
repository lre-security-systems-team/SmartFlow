# -*- coding:utf-8 -*-

import pandas as pd
from sklearn.ensemble import IsolationForest


class Forest:
    """
    Class for Isolation Forest algorithms.
    Isolation Forest is an unsupervised machine learning algorithm


    Analyse a dataset and isolate every data using a Decision Tree algorithm.
    Each data in the dataset is then assigned an anomaly score
    that will allow the program to decide whether or not this data is an outlier.

    Parameters
    ----------
    n_estimators : int or float
        The number of base estimators in the ensemble
    max_samples : "auto", int or float
        The number of samples to draw from X to train each base estimator
    contamination : 'auto' or float
        The amount of contamination of the data set
    """

    def __init__(self, n_estimators=200, max_samples='auto', contamination=0.11):
        """
        :rtype: smartflow.Forest
        :type n_estimators: int
        :type max_samples: float
        :type contamination: float
        """
        # Parameters for the Isolation Forest algorithms
        self.__esti = n_estimators
        self.__max_s = max_samples
        self.__cont = contamination

    def iso_mean(self, dataframe):
        """
        Performs an isolation forest on the mean data.
        Returns a dataframe containing the data identified as outliers

        Parameters
        ----------
        dataframe : pandas.DataFrame or pandas.Series
            Dataframe or Series to be analysed

        Returns
        ----------
        pandas.DataFrame
        """
        # Instantiate an Isolation Forest object
        # and provide him with the dataset to be analysed
        anomaly = pd.DataFrame()
        model = IsolationForest(
            n_estimators=self.__esti, max_samples=self.__max_s, contamination=self.__cont)
        if dataframe[['Values']].empty == False:
            model.fit(dataframe[['Values']])

            # Create a new column named 'score' containing the isolation score of each data
            dataframe['score'] = model.decision_function(dataframe[['Values']])
            # Create a new column named 'anomaly'
            # where every data considered as outliers by the algorithm is represented by a -1
            # and the data not considered as outliers are represented by a 1
            dataframe['anomaly'] = model.predict(dataframe[['Values']])

            # Keeps only the rows where an anomaly is identified
            anomaly = dataframe.loc[dataframe['anomaly'] == -1]
            # Getting rid of the columns 'anomaly which is no longer useful
            anomaly = anomaly.drop(columns='anomaly')

        return anomaly
