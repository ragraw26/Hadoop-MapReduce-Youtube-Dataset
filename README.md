# YouTube Analytics with Hadoop MapReduce

[Live results site](https://ragraw26.github.io/ADBMSFINALPROJECT/)

Graduate project for Advanced Big Data Management Systems at Northeastern University (2017). It analyzes a large YouTube video dataset on Apache Hadoop using classic MapReduce design patterns, with additional analysis in Apache Pig. The results are published as a Tableau-backed website.

## What it does

Each folder is a standalone MapReduce job that answers one question about the dataset:

| Job | Question it answers | Pattern |
|-----|---------------------|---------|
| `AverageRating_Youtube` | Average rating and comment count per video | Summarization with a combiner |
| `Rating_Summerization` | Min, max and count of ratings | Summarization (custom Writable tuple) |
| `Top10_Categories` | Top 10 video categories | Top-N with a custom sort comparator |
| `Top_Youtube` | Most popular videos | Top-N |
| `BinningbyCategories` | Split videos into files by category | Binning |
| `Youtube_Categories`, `Youtube_Views` | Counts and views by category | Summarization |
| `searchbyVideo` | Look up a specific video | Filtering |
| `FollowerRecommendation` | Suggest new uploaders to follow | Recommendation |
| `Pig Analysis/` | Ad hoc analysis of the same data in Pig Latin | Pig |

I also optimized the jobs with combiners, custom partitioning and a file-merging step to reduce the number of small output files.

## Tech stack

Java · Apache Hadoop 2.7.3 (HDFS, MapReduce) · Apache Pig · HBase · Tableau · NetBeans / Ant

## Run a job

You need Java 8 and a Hadoop 2.x cluster or a single-node setup.

```bash
# 1. Put the YouTube dataset into HDFS
hdfs dfs -mkdir -p /youtube/input
hdfs dfs -put youtube_data.txt /youtube/input/

# 2. Run any job with its prebuilt jar (found in each folder's dist/ directory)
hadoop jar Top10_Categories/dist/Top10_Categories.jar /youtube/input /youtube/output/top10

# 3. Read the results
hdfs dfs -cat /youtube/output/top10/part-r-00000
```

To rebuild a job, open its folder in NetBeans or run `ant jar` inside it.

Run the Pig analysis:

```bash
pig -f "Pig Analysis/youtube_analysis.pig"
```

## Repository contents

- One folder per MapReduce job (source in `src/`, prebuilt jar in `dist/`)
- `Pig Analysis/`: Pig script and results
- `Result/`: sample job outputs
- `ADBMS_FinalProject_RajatAgrawal.docx`: project report

## Author

**Rajat Agrawal** · [Portfolio](https://ragraw26.github.io) · [LinkedIn](https://www.linkedin.com/in/ragraw26)
