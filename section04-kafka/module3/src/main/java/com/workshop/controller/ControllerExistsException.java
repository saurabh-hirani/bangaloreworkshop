package com.workshop.controller;

/**
 * Exception thrown when attempting to elect a controller when one already exists.
 * This ensures only one broker becomes the controller at a time.
 */
public class ControllerExistsException extends RuntimeException {
    private final int controllerId;

    public ControllerExistsException(int controllerId) {
        this.controllerId = controllerId;
    }

    public int getControllerId() {
        return controllerId;
    }
}

