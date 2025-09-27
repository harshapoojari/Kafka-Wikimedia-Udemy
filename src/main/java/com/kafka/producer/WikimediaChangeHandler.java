package com.kafka.producer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.launchdarkly.eventsource.MessageEvent;
import com.launchdarkly.eventsource.background.BackgroundEventHandler;

public class WikimediaChangeHandler implements BackgroundEventHandler{
	
	KafkaProducer<String, String> kafkaProducer;
	String topic;
	private static final Logger logger = LoggerFactory.getLogger(WikimediaChangeHandler.class);
	
	public WikimediaChangeHandler(KafkaProducer<String, String> kafkaProducer, String topic) {
		this.kafkaProducer = kafkaProducer;
		this.topic = topic;
	}

	@Override
	public void onOpen() throws Exception {
		// nothinh
		
	}

	@Override
	public void onClosed() throws Exception {
//		kafkaProducer.close();
	}

	@Override
	public void onMessage(String event, MessageEvent messageEvent) throws Exception {
		logger.info(messageEvent.getData());
		// asyncronous
		try {
			kafkaProducer.send(new ProducerRecord<>(topic, messageEvent.getData()));
	    } catch (Exception e) {
	        logger.error("Error sending message to Kafka", e);
	    };
		
	}

	@Override
	public void onComment(String comment) throws Exception {
		// nothinh here
		
	}

	@Override
	public void onError(Throwable t) {
		logger.error("Error in Streaming",t.getMessage());
		
	}

	
}
