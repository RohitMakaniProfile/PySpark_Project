class Log4j(object):
    def __init__(self, spark):
        log4j = spark._jvm.org.apache.log4j
        self.logger = log4j.LogManager.getLogger("RetailETL")

    def info(self, m): self.logger.info(m)
    def warn(self, m): self.logger.warn(m)
    def error(self, m): self.logger.error(m)
