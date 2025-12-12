"""
spark.py
~~~~~~~~
Helper to start Spark and Log4j logger.
"""

import __main__
import json
from os import environ, listdir, path

from pyspark import SparkFiles
from pyspark.sql import SparkSession

from dependencies import logging


def start_spark(app_name='my_spark_app',
                master='local[*]',
                jar_packages=None,
                files=None,
                spark_config=None):

    if jar_packages is None:
        jar_packages = []
    if files is None:
        files = []
    if spark_config is None:
        spark_config = {}

    # detect execution environment
    flag_repl = not hasattr(__main__, '__file__')
    flag_debug = 'DEBUG' in environ.keys()

    if not (flag_repl or flag_debug):
        # cluster / spark-submit mode
        spark_builder = (
            SparkSession
            .builder
            .appName(app_name)
        )
    else:
        # local / notebook / DEBUG mode
        spark_builder = (
            SparkSession
            .builder
            .master(master)
            .appName(app_name)
        )

        if jar_packages:
            spark_jars_packages = ','.join(list(jar_packages))
            spark_builder = spark_builder.config('spark.jars.packages', spark_jars_packages)

        if files:
            spark_files = ','.join(list(files))
            spark_builder = spark_builder.config('spark.files', spark_files)

        for key, val in spark_config.items():
            spark_builder = spark_builder.config(key, val)

    # create session and logger
    spark_sess = spark_builder.getOrCreate()
    spark_logger = logging.Log4j(spark_sess)

    # load config.json if present (from --files)
    spark_files_dir = SparkFiles.getRootDirectory()
    config_files = [
        filename
        for filename in listdir(spark_files_dir)
        if filename.endswith('config.json')
    ]

    if config_files:
        path_to_config_file = path.join(spark_files_dir, config_files[0])
        with open(path_to_config_file, 'r') as config_file:
            config_dict = json.load(config_file)
        spark_logger.warn('loaded config from ' + config_files[0])
    else:
        spark_logger.warn('no config file found')
        config_dict = None

    return spark_sess, spark_logger, config_dict
