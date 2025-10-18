#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

import sys
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: structured_network_wordcount.py <hostname> <port>", file=sys.stderr)
        sys.exit(-1)

    host = sys.argv[1]
    port = int(sys.argv[2])

    spark = SparkSession\
        .builder\
        .appName("StructuredNetworkWordCount")\
        .getOrCreate()

    # Create DataFrame representing the stream of input lines from connection to host:port
    lines = spark\
        .readStream\
        .format('socket')\
        .option('host', host)\
        .option('port', port)\
        .load()
    
    spark.sparkContext.setLogLevel("WARN")  # This suppresses the info logs

    # Split the lines into words
    words = lines.select(
        # explode turns each item in an array into a separate row
        F.explode(
            F.split(lines.value, ' ')
        ).alias('word')
    )

    words_with_length = words.withColumn('word_length', F.length('word'))

    words_with_length_count = words_with_length.groupBy('word_length').count()

    average_length = words_with_length.groupBy().agg(F.avg('word_length').alias('avg_length'))

    # Combining result

    words_with_avg_length = words_with_length_count.withColumn('avg_length', F.lit(None))

    avg_length_df = average_length.withColumn('count', F.lit(None))\
                                  .withColumn('word_length', F.lit(None))

    avg_length_df = avg_length_df.select('word_length', 'count', 'avg_length')
    words_with_avg_length = words_with_avg_length.select('word_length', 'count', 'avg_length')

    combined_df = avg_length_df.union(words_with_avg_length)

    query = combined_df\
        .writeStream\
        .outputMode('complete')\
        .format('console')\
        .start()

    query.awaitTermination()