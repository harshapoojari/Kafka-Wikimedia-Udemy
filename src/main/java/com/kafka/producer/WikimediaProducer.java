package com.kafka.producer;

import java.net.URI;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import com.launchdarkly.eventsource.ConnectStrategy;
import com.launchdarkly.eventsource.EventSource;
import com.launchdarkly.eventsource.background.BackgroundEventHandler;
import com.launchdarkly.eventsource.background.BackgroundEventSource;

public class WikimediaProducer {
	public static void main(String[] args) throws InterruptedException {

		String bootstrapServer = "localhost:9092";

		// create Producer Properties
		Properties properties = new Properties();
		properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServer);
		properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
		properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

		// create Producer
		KafkaProducer<String, String> producer = new KafkaProducer<String, String>(properties);

		String topic = "wikimedia.recentchange";

		BackgroundEventHandler handler = new WikimediaChangeHandler(producer, topic);
		String url = "https://stream.wikimedia.org/v2/stream/recentchange";
		EventSource.Builder eventSourceBuilder = new EventSource.Builder(
				ConnectStrategy.http(URI.create(url)).connectTimeout(3, TimeUnit.SECONDS).header("User-Agent", "My Wikimedia Producer/1.0 kafka@harshpoojarithor@gmai.com"));
		BackgroundEventSource.Builder builder = new BackgroundEventSource.Builder(handler, eventSourceBuilder);
		BackgroundEventSource eventSource = builder.build();
		
		try {
			// start producer in another thread
		    eventSource.start();
		    
			//produce 10 mins and then block
		    TimeUnit.MINUTES.sleep(10);
		} finally {
		    eventSource.close();
		    producer.close();
		}
	}
}
