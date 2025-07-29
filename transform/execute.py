import sys
import os
from pyspark.sql import SparkSession
from pyspark.sql import types as T
from pyspark.sql import functions as F

def create_spark_session():
    return SparkSession.builder.appName("SpotifyDataTransform").getOrCreate()

def load_and_clean(spark, input_dir, output_dir):
    artists_schema = T.StructType([
        T.StructField("id", T.StringType(), False),
        T.StructField("followers", T.FloatType(), False),
        T.StructField("genres", T.StringType(), False),
        T.StructField("name", T.StringType(), False),
        T.StructField("popularity", T.IntegerType(), False)
    ])

    albums_schema = T.StructType([
        T.StructField("id", T.StringType(), False),
        T.StructField("name", T.StringType(), True),
        T.StructField("release_date", T.StringType(), True),
        T.StructField("total_tracks", T.IntegerType(), True),
        T.StructField("album_type", T.StringType(), True),
        T.StructField("artist_id", T.StringType(), True)
    ])
    
    recommendations_schema = T.StructType([
        T.StructField("id", T.StringType(), False),
        T.StructField("related_ids", T.ArrayType(T.StringType()), True)
    ])
    
    track_schema = T.StructType([
        T.StructField("id", T.StringType(), False),
        T.StructField("name", T.StringType(), True),
        T.StructField("popularity", T.IntegerType(), True),
        T.StructField("duration_ms", T.IntegerType(), True),
        T.StructField("explicit", T.IntegerType(), True),
        T.StructField("artists", T.StringType(), False),
        T.StructField("id_artists", T.StringType(), True),
        T.StructField("release_date", T.StringType(), True),
        T.StructField("danceability", T.FloatType(), True),
        T.StructField("energy", T.FloatType(), True),
        T.StructField("key", T.IntegerType(), False),
        T.StructField("loudness", T.FloatType(), True),
        T.StructField("mode", T.IntegerType(), True),
        T.StructField("speechiness", T.FloatType(), True),
        T.StructField("acousticness", T.FloatType(), True),
        T.StructField("instrumentalness", T.FloatType(), False),
        T.StructField("liveness", T.FloatType(), True),
        T.StructField("valence", T.FloatType(), True),
        T.StructField("tempo", T.FloatType(), True),
        T.StructField("time_signature", T.IntegerType(), True)
    ])
    
    # Load data
    artists_df = spark.read.schema(artists_schema).csv(os.path.join(input_dir, "artists.csv"), header=True)
    albums_df = spark.read.schema(albums_schema).csv(os.path.join(input_dir, "albums.csv"), header=True)
    recommendations_df = spark.read.schema(recommendations_schema).json(os.path.join(input_dir, "fixed_da.json"))
    tracks_df = spark.read.schema(track_schema).csv(os.path.join(input_dir, "tracks.csv"), header=True)

    # Clean data
    artists_df = artists_df.dropDuplicates(["id"]).filter("id is not null")
    albums_df = albums_df.dropDuplicates(["id"]).filter("id is not null")
    tracks_df = tracks_df.dropDuplicates(["id"]).filter("id is not null")
    recommendations_df = recommendations_df.dropDuplicates(["id"]).filter("id is not null")

    # Convert id_artists to array
    tracks_df = tracks_df.withColumn("id_artists", F.split(F.col("id_artists"), ","))

    # Save cleaned data
    artists_df.write.mode("overwrite").parquet(os.path.join(output_dir, "artists"))
    albums_df.write.mode("overwrite").parquet(os.path.join(output_dir, "albums"))
    tracks_df.write.mode("overwrite").parquet(os.path.join(output_dir, "tracks"))
    recommendations_df.write.mode("overwrite").parquet(os.path.join(output_dir, "recommendations"))

    return artists_df, albums_df, tracks_df, recommendations_df

def create_master_table(artists_df, albums_df, tracks_df, rec_df, output_dir):
    exploded_tracks = tracks_df.withColumn("artist_id", F.explode(F.col("id_artists")))

    artists_df_renamed = artists_df.withColumnRenamed("id", "artist_ref_id") \
                                   .withColumnRenamed("name", "artist_name") \
                                   .withColumnRenamed("popularity", "artist_popularity")

    albums_df_renamed = albums_df.withColumnRenamed("id", "album_id") \
                                 .withColumnRenamed("name", "album_name")

    rec_df_renamed = rec_df.withColumnRenamed("id", "rec_track_id")

    master_df = exploded_tracks \
        .join(artists_df_renamed, exploded_tracks.artist_id == artists_df_renamed.artist_ref_id, "left") \
        .join(albums_df_renamed, exploded_tracks.album_id == albums_df_renamed.album_id, "left") \
        .join(rec_df_renamed, exploded_tracks.id == rec_df_renamed.rec_track_id, "left") \
        .select(
            "artist_id",
            "artist_name",
            "album_id",
            "album_name",
            exploded_tracks.id.alias("track_id"),
            exploded_tracks.name.alias("track_name")
        )

    master_df.write.mode("overwrite").parquet(os.path.join(output_dir, "master"))

def create_additional_datasets(output_dir, artists_df, tracks_df, rec_df):
    exploded_rec = rec_df.withColumn("recommended_id", F.explode("related_ids"))
    exploded_rec.write.mode("overwrite").parquet(os.path.join(output_dir, "recommendation_exploded"))

    track_artist_map = tracks_df.withColumn("artist_id", F.explode("id_artists")) \
                                .select("id", "artist_id")
    track_artist_map.write.mode("overwrite").parquet(os.path.join(output_dir, "track_artist_mapping"))

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python transform/execute.py <input_dir> <output_dir>")
        sys.exit(1)

    input_path = sys.argv[1]
    output_path = sys.argv[2]

    spark = create_spark_session()
    artists_df, albums_df, tracks_df, rec_df = load_and_clean(spark, input_path, output_path)
    create_master_table(artists_df, albums_df, tracks_df, rec_df, output_path)
    create_additional_datasets(output_path, artists_df, tracks_df, rec_df)
    print("✅ Transformation completed!")

