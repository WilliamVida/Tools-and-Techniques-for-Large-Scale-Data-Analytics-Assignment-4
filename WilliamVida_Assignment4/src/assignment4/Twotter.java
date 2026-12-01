package assignment4;

import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.stream.Stream;

public class Twotter {

	static int port = 9999;

	static String[] subjects = { "@nora", "@jeff" };

	static String[] predicates = { "sells", "likes", "hates", "buys" };

	static String[] objects1 = { "#bitcoin", "#shares", "#dogecoin", "@jeff", "@nora" };

	static String[] objects = Stream.of(objects1, subjects).flatMap(Stream::of).toArray(String[]::new);

	static String randomSentence() {
		String subject = subjects[(int) (Math.random() * subjects.length)];
		String predicate = predicates[(int) (Math.random() * predicates.length)];
		String object = objects1[(int) (Math.random() * objects1.length)];

		return subject + " " + predicate + " " + object;
	}

	@SuppressWarnings("resource")
	public static void main(String[] args) {
		System.out.println("Twotter server waiting for connection at port " + port + "...");

		try {
			ServerSocket s = new ServerSocket(port);

			Socket cs = s.accept();

			System.out.println("Client connected. Serving twoots...");

			PrintWriter pw = new PrintWriter(cs.getOutputStream());

			for (;;) {
				String twoot = randomSentence();

				System.out.println("Emitting: " + twoot);

				pw.println(twoot);

				pw.flush();
			}

		} catch (Exception e) {
			e.printStackTrace();
		}

	}

}
