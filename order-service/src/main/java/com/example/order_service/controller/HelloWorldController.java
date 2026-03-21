package com.example.order_service.controller;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class HelloWorldController {

	@GetMapping({"/hello", "/helloworld"})
	public String helloWorld() {
		return "helloworld";
	}
}

