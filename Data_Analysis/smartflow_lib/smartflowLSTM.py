import numpy as np
import math
import tensorflow as tf
import keras
from keras import optimizers, Sequential
from keras.models import Model
from tensorflow.keras.utils import plot_model
from keras.layers import Dense, LSTM, RepeatVector, TimeDistributed
from keras.callbacks import ModelCheckpoint, TensorBoard
import numpy as np
from numpy import arange, sin, pi, random
from sklearn.metrics import precision_recall_curve
from sklearn.metrics import precision_score
from sklearn.metrics import recall_score
from sklearn.metrics import f1_score
from sklearn.metrics import accuracy_score
from sklearn.model_selection import train_test_split
import scipy.integrate as integrate
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import confusion_matrix, precision_recall_curve
from sklearn.metrics import recall_score, classification_report, auc, roc_curve
from sklearn.metrics import precision_recall_fscore_support, f1_score
from sklearn.neighbors._kde import KernelDensity
from sklearn.model_selection import GridSearchCV
from scipy.stats import pearsonr
import builtins
import json
from os import path
import pandas as pd
from sklearn import svm

np.random.seed(1234)
PYTHONHASHSEED = 0

from sklearn import preprocessing
from sklearn.metrics import confusion_matrix, recall_score, precision_score
from keras.models import Sequential
from keras.layers import Dense, Dropout, LSTM, Activation

# Set the path to the configuration file
# and load it in a dictionary
CUR_PATH = path.dirname(__file__)
PATH_TO_CONFIG = path.join(CUR_PATH, "../config.json")
with open(PATH_TO_CONFIG, 'r') as config_file:
    conf_file = json.load(config_file)
config_file.close()

def flatten(X):
    '''
    Flatten a 3D array.

    Input
    X            A 3D array for lstm, where the array is sample x sequence length x features.

    Output
    flattened_X  A 2D array, sample x features.
    '''
    flattened_X = np.empty((X.shape[0], X.shape[2]))  # sample x features array.
    for i in range(X.shape[0]):
        flattened_X[i] = X[i, (X.shape[1]-1), :]
    return(flattened_X)

#KDE
def kde_sklearn(x, bandwidth=0.2, **kwargs):
	x_grid = np.linspace(x.min() - 0.9*x.min(), x.max() + x.max(), 500)
	"""Kernel Density Estimation with Scikit-learn"""
	kde_skl = KernelDensity(bandwidth=bandwidth, **kwargs)
	kde_skl.fit(x[:, np.newaxis])
	# score_samples() returns the log-likelihood of the samples
	log_pdf = kde_skl.score_samples(x_grid[:, np.newaxis])
	return np.exp(log_pdf), x_grid


# Get the threshold for being an anomaly
def FindThreshold(x,h,p):
    tau=0
    x.sort()
    for i in range(len(x)):
        int_K = integrate.quad(lambda s: (1/(h*np.sqrt(2*np.pi)))*np.exp(-0.5*(s-p)/h), (i-1)/len(x), i/len(x))
        tau=tau+int_K[0]*x[i]
    return tau

# To normalise the data
def z_norm(result):
    result_mean = result.mean()
    result_std = result.std()
    normal = result - result_mean
    normal = normal / result_std
    return normal

# Take the data and return a train and test dataset with normalized data as np.array()
def get_split_prep_data(data,split = 0.7,sl= 11):
    df=data
    norm_val=[]
    for elm in df['Values']:
        norm_val.append(elm)
    print("Length of Data", len(norm_val))
    norm_val = np.array(norm_val)

    result = []
    for index in range(0, len(norm_val) - sl):
        result.append(norm_val[index: index + sl])
    result = np.array(result)  # shape (samples, sequence_length)
    normalized = z_norm(result)
    print(result)
    frame = pd.DataFrame(columns=['index','values','n_values'])
    i = 0
    for elm in result:
        frame = frame.append({"index":i,"values":elm,'n_values':normalized[i]},ignore_index=True)
        i = i + 1
    #print(frame)
    train, test = train_test_split(frame, test_size = 1-split)

    return train,test

class SmartflowLSTM:
    """
    class for LSTM algorithms

    Parameters are to be found in Data_Analysis/config.json

    """


    def __init__(self):

        self.parameters = conf_file.get("LSTM")

    def anomaly_LSTM(self,dataframe):
        """
        Performs a fit of the lstm model base on input parameters and data on timeframe
        then predict anomaly on the timeframe on the mean data
        return the dataframe with anomaly
        """
        result = pd.DataFrame()
        if dataframe[['Values']].empty == False:
            lstm_autoencoder = Sequential()

            # Encoder
            lstm_autoencoder.add(LSTM(self.parameters["num_cells"]*4, activation='relu', input_shape=(self.parameters["sequence_length"], 1), return_sequences=True))
            lstm_autoencoder.add(LSTM(self.parameters["num_cells"], activation='relu', return_sequences=False))
            lstm_autoencoder.add(RepeatVector(self.parameters["sequence_length"]))
            # Decoder
            lstm_autoencoder.add(LSTM(self.parameters["num_cells"], activation='relu', return_sequences=True))
            lstm_autoencoder.add(LSTM(self.parameters["num_cells"]*4, activation='relu', return_sequences=True))
            lstm_autoencoder.add(TimeDistributed(Dense(1)))


            adam = optimizers.Adam(self.parameters["learning_rate"])
            lstm_autoencoder.compile(loss='mse', optimizer=adam)

            cp = ModelCheckpoint(filepath="lstm_autoencoder_classifier.h5",
                                           save_best_only=True,
                                           verbose=0)

            tb = TensorBoard(log_dir='./logs',
                            histogram_freq=0,
                            write_graph=True,
                            write_images=True)
            #print(dataframe)

            # ------------------ Shaping data to fit and predict -------------------------------
            train,test = get_split_prep_data(data=dataframe,sl = self.parameters["sequence_length"])
            to_reshape_train = train['n_values'].sort_index().to_list()
            #print(to_reshape_train)
            to_reshape_train = np.array(to_reshape_train)
            to_reshape_test = test['n_values'].sort_index().to_list()
            to_reshape_test = np.array(to_reshape_test)
            #print(to_reshape_train[0])
            X_train = np.reshape(to_reshape_train, (to_reshape_train.shape[0], to_reshape_train.shape[1], 1))
            X_test = np.reshape(to_reshape_test, (to_reshape_test.shape[0], to_reshape_test.shape[1], 1))
            #print(X_train[0])
            # --------------------------------------------------------------------------------------


            # --------------------------- fit data --------------------------------------------------
            X_train_X, X_valid = train_test_split(X_train, test_size=self.parameters["DATA_SPLIT_PCT"],random_state=self.parameters["SEED"])

            lstm_autoencoder_history = lstm_autoencoder.fit(X_train_X, X_train_X,
                                                    epochs=self.parameters["epochs"],
                                                    batch_size=self.parameters["batch_size"],
                                                    validation_data=(X_valid, X_valid),
                                                    verbose=2, callbacks = [keras.callbacks.EarlyStopping(monitor='val_loss', min_delta=0, patience=10, verbose=0, mode='auto')]).history
            # ----------------------------------------------------------------------------------------

            # ----------------------- predict and detect anomaly -------------------------------------
            train_ano = lstm_autoencoder.predict(X_train)
            test_ano = lstm_autoencoder.predict(X_test)

            # mean square error
            mse = np.mean(np.power(flatten(X_test) - flatten(test_ano), 2), axis=1)
            mse_train = np.mean(np.power(flatten(X_train) - flatten(train_ano), 2), axis=1)
            #print(mse)
            #print(mse_train)

            #OCSVM
            e=X_train - train_ano
            nsamples, nx, ny = e.shape
            d2_e = e.reshape((nsamples,nx*ny))
            clf = svm.OneClassSVM(nu=0.0055, kernel="rbf", gamma=1.5)
            clf.fit(d2_e)
            e_t=X_test - test_ano
            nsamples, nx, ny = e_t.shape
            d2_e_t = e_t.reshape((nsamples,nx*ny))
            y_scores = clf.predict(d2_e_t)
            y_scores_train = clf.predict(d2_e)

            # ------------------------------------------------------------------------------------------

            # --------------------- reconstruct index of data with prediction --------------------------
            anomaly = np.concatenate((y_scores,y_scores_train))

            train['Anomaly']= y_scores_train
            test['Anomaly']= y_scores
            unsplit = train.append(test)

            un = np.ones(self.parameters["sequence_length"],dtype=int)
            dataframe['Anomaly']= np.concatenate((unsplit['Anomaly'].sort_index(),un))
            result = dataframe.loc[dataframe['Anomaly'] == -1]
            result = result.drop(columns='Anomaly')


        # return value and timestamp of anomalous data
        return result
