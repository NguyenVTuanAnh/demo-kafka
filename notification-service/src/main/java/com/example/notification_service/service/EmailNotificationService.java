package com.example.notification_service.service;

import jakarta.mail.internet.AddressException;
import jakarta.mail.internet.InternetAddress;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class EmailNotificationService {

	private final JavaMailSender mailSender;

	@Value("${app.mail.from}")
	private String fromEmail;

	@Value("${app.mail.to}")
	private String toEmail;

	public void sendOrderNotification(String subject, String body) {
		String normalizedFrom = normalizeAndValidateEmail(fromEmail, "app.mail.from");
		String normalizedTo = normalizeAndValidateEmail(toEmail, "app.mail.to");

		SimpleMailMessage message = new SimpleMailMessage();
		message.setFrom(normalizedFrom);
		message.setTo(normalizedTo);
		message.setSubject(subject);
		message.setText(body);
		mailSender.send(message);
	}

	private String normalizeAndValidateEmail(String raw, String propertyName) {
		if (raw == null || raw.isBlank()) {
			throw new IllegalStateException("Missing mail config: " + propertyName);
		}

		String normalized = raw.trim();
		try {
			InternetAddress address = new InternetAddress(normalized);
			address.validate();
			return address.getAddress();
		} catch (AddressException e) {
			throw new IllegalStateException("Invalid email in " + propertyName + ": " + normalized, e);
		}
	}
}
