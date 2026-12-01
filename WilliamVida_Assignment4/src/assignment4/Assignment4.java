package assignment4;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.spark.SparkConf;
import org.apache.spark.streaming.Durations;
import org.apache.spark.streaming.api.java.JavaDStream;
import org.apache.spark.streaming.api.java.JavaPairDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;

import scala.Tuple2;

public class Assignment4 {

	public static void main(String[] args) throws IOException, InterruptedException {
		SparkConf conf = new SparkConf().setAppName("Question1").setMaster("local[*]").set("spark.executor.memory",
				"16g");

		// Set the time interval to two seconds.
		@SuppressWarnings("deprecation")
		JavaStreamingContext jssc = new JavaStreamingContext(conf, Durations.seconds(2));
		jssc.sparkContext().setLogLevel("ERROR");

		// Get the twoots from the port.
		JavaDStream<String> twoots = jssc.socketTextStream("localhost", 9999);

		// Question 1 start.
		// Process each RDD created.
		twoots.foreachRDD(rdd -> {
			// Get a random sample of five twoots.
			List<String> twootsSample = rdd.takeSample(false, 5);

			// Print the twoots.
			for (String twoot : twootsSample) {
				System.out.println("Twoot: " + twoot + getCurrentTime());
			}
		});
		// Question 1 end.

		// Question 2 start.
		JavaDStream<String> hashtagsAndUsernames = twoots.flatMap(twoot -> {
			// Get all of the hashtags and usernames by getting the words that start with #
			// or @.
			// https://www.w3schools.com/java/java_regex.asp
			// https://stackoverflow.com/a/32830815
			List<String> matches = new ArrayList<String>();
			Pattern pattern = Pattern.compile("([#@])\\w+");
			Matcher matcher = pattern.matcher(twoot);

			while (matcher.find()) {
				matches.add(matcher.group(0));
			}

			return matches.iterator();
		});

		// Convert each hashtag and username to key-value pairs.
		JavaPairDStream<String, Integer> hashtagsAndUsernamesPairs = hashtagsAndUsernames
				.mapToPair(s -> new Tuple2<>(s, 1));

		// Count the total number of occurrences of the hashtags and usernames within
		// the window.
		JavaPairDStream<String, Integer> windowedWordCounts = hashtagsAndUsernamesPairs
				.reduceByKeyAndWindow((i1, i2) -> i1 + i2, Durations.seconds(6), Durations.seconds(2));

		// Process each RDD created.
		windowedWordCounts.foreachRDD(rdd -> {
			// Get a random sample of five hashtags or usernames.
			List<Tuple2<String, Integer>> counts = rdd.takeSample(false, 5, 42);

			// Print the hashtag or username and its count.
			for (Tuple2<String, Integer> count : counts) {
				System.out.println("Hashtag or username: " + count._1 + ", count: " + count._2 + getCurrentTime());
			}
		});
		// Question 2 end.

		// Question 3 start.
		JavaDStream<String> hashtags = twoots.flatMap(twoot -> {
			// Get all of the hashtags by getting the words that start with #.
			// https://www.w3schools.com/java/java_regex.asp
			// https://stackoverflow.com/a/32830815
			List<String> matches = new ArrayList<String>();
			Pattern pattern = Pattern.compile("([#])\\w+");
			Matcher matcher = pattern.matcher(twoot);

			while (matcher.find()) {
				matches.add(matcher.group(0));
			}

			return matches.iterator();
		});

		// Convert each hashtag to key-value pairs.
		JavaPairDStream<String, Integer> hashtagPairs = hashtags.mapToPair(s -> new Tuple2<>(s, 1));

		// Count the total number of occurrences of the hashtags within the window.
		JavaPairDStream<String, Integer> windowedHashtagCounts = hashtagPairs.reduceByKeyAndWindow((i1, i2) -> i1 + i2,
				Durations.seconds(6), Durations.seconds(2));

		// Process each RDD created.
		windowedHashtagCounts.foreachRDD(rdd -> {
			// Check if the RDD contains any hashtag counts.
			if (!rdd.isEmpty()) {
				// Get the tuple with the highest frequency.
				Tuple2<String, Integer> mostFrequent = rdd.reduce((v1, v2) -> {
					if (v1._2 > v2._2) {
						return v1;
					} else {
						return v2;
					}
				});

				// Print the most common hashtag and its count.
				System.out.println(
						"Most common hashtag: " + mostFrequent._1 + ", count: " + mostFrequent._2 + getCurrentTime());
			} else {
				System.out.println("There are no hashtags.");
			}
		});
		// Question 3 end.

		// Question 4 start.
		JavaDStream<String> words = twoots.flatMap(twoot -> {
			// Get all of the words.
			// https://stackoverflow.com/a/54104523
			return Arrays.asList(twoot.trim().split("\\s+")).iterator();
		});

		// Convert each word to key-value pairs.
		JavaPairDStream<String, Integer> wordPairs = words.mapToPair(s -> new Tuple2<>(s, 1));

		// Count the total number of occurrences of the words within the window.
		JavaPairDStream<String, Integer> wordCounts = wordPairs.reduceByKeyAndWindow((i1, i2) -> i1 + i2,
				Durations.seconds(6), Durations.seconds(2));

		// Process each RDD created.
		wordCounts.foreachRDD(rdd -> {
			// Check if the RDD contains any word counts.
			if (!rdd.isEmpty()) {
				// Count the total number of words in the window.
				// https://www.baeldung.com/java-stream-sum
				Long totalWordCount = rdd.values().reduce((v1, v2) -> v1 + v2).longValue();

				// Check if the totalWordCount is bigger than 0 to avoid division by 0.
				if (totalWordCount > 0) {
					// Check if the words start with a # or @, and take a sample.
					List<Tuple2<String, Integer>> counts = rdd.filter(w -> w._1.startsWith("#") || w._1.startsWith("@"))
							.takeSample(false, 5, 42);

					for (Tuple2<String, Integer> count : counts) {
						// Calculate the word frequency as a double.
						double wordFrequencies = (double) count._2 / totalWordCount;

						// Print the hashtag or username and its word frequency.
						System.out.println("Hashtag or username: " + count._1 + ", word frequency: " + wordFrequencies
								+ getCurrentTime());
					}
				} else {
					System.out.println("There are no word counts.");
				}
			}
		});
		// Question 4 end.

		jssc.start();

		try {
			jssc.awaitTermination();
		} catch (InterruptedException e) {
			e.printStackTrace();
		}

		jssc.stop();
		jssc.close();
	}

	// Method to get the current date and time for informational purposes.
	private static String getCurrentTime() {
		// https://www.w3schools.com/java/java_date.asp
		LocalDateTime myDateObj = LocalDateTime.now();
		DateTimeFormatter myFormatObj = DateTimeFormatter.ofPattern("dd-MM-yyyy HH:mm:ss");
		String formattedDate = myDateObj.format(myFormatObj);
		return " | Date and Time: " + formattedDate;
	}

}
