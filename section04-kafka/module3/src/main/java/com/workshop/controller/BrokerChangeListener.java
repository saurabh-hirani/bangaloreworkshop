package com.workshop.controller;

import org.I0Itec.zkclient.IZkChildListener;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Listener that detects broker joins and failures in the cluster.
 * 
 * This listener watches the /brokers/ids path in ZooKeeper. When brokers
 * join or leave the cluster, ZooKeeper notifies this listener with the
 * current list of broker IDs.
 * 
 * The listener then:
 * 1. Compares the new list with the controller's cached list
 * 2. Identifies newly added brokers
 * 3. Identifies removed (failed) brokers
 * 4. Updates the controller's state
 * 5. Triggers partition leader re-election if needed
 * 
 * Reference implementation: distrib-broker-java BrokerChangeListener
 */
public class BrokerChangeListener implements IZkChildListener {
    private static final Logger logger = Logger.getLogger(BrokerChangeListener.class.getName());

    private final ZkController controller;

    /**
     * Creates a new broker change listener.
     * 
     * @param controller The controller to notify of broker changes
     */
    public BrokerChangeListener(ZkController controller) {
        this.controller = controller;
    }

    /**
     * Called by ZooKeeper when the children of /brokers/ids change.
     * 
     * This happens when:
     * - A new broker starts and registers (ephemeral node created)
     * - A broker crashes or stops (ephemeral node deleted)
     * 
     * @param parentPath The path being watched ("/brokers/ids")
     * @param liveBrokerIds The current list of broker IDs
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * @Override
     * public void handleChildChange(String parentPath, List<String> liveBrokerIds)  {
     *     logger.info("Broker change listener fired for path "  + parentPath +
     *             " with children " + String.join(",", liveBrokerIds));
     *     synchronizeBrokerListWithController(
     *             liveBrokerIds.stream().map((i -> Integer.parseInt(i))).collect(Collectors.toSet()));
     * }
     */
    @Override
    public void handleChildChange(String parentPath, List<String> liveBrokerIds) {
        logger.info("Broker change detected at path " + parentPath + 
                   " with brokers: " + String.join(",", liveBrokerIds));
        
        // Convert string IDs to integers
        Set<Integer> newLiveBrokerIds = liveBrokerIds.stream()
                .map(Integer::parseInt)
                .collect(Collectors.toSet());
        
        // Synchronize controller's view with actual live brokers
        synchronizeBrokerListWithController(newLiveBrokerIds);
    }

    /**
     * Synchronizes the controller's cached broker list with the actual live brokers.
     * 
     * This method:
     * 1. Determines which brokers are newly added
     * 2. Determines which brokers have been removed
     * 3. Notifies the controller to handle these changes
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * void synchronizeBrokerListWithController(Set<Integer> newLiveBrokerIds) {
     *     try {
     *         Set<Integer> existingLiveBrokerIds = controller.getCurrentLiveBrokerIds();
     *         Set<Integer> addedBrokerIds = findNewlyAddedBrokerIds(existingLiveBrokerIds, newLiveBrokerIds);
     *         Set<Integer> removedBrokerIds = findRemovedBrokerIds(existingLiveBrokerIds, newLiveBrokerIds);
     *         controller.processNewlyAddedBrokers(addedBrokerIds);
     *         controller.processRemovedBrokers(removedBrokerIds);
     *     } catch (Throwable e) {
     *         logger.error("Error while synchronizing broker list", e);
     *     }
     * }
     */
    void synchronizeBrokerListWithController(Set<Integer> newLiveBrokerIds) {
        try {
            // Get the controller's current view of live brokers
            Set<Integer> existingLiveBrokerIds = controller.getCurrentLiveBrokerIds();
            
            // Find newly added brokers
            Set<Integer> addedBrokerIds = findNewlyAddedBrokerIds(existingLiveBrokerIds, newLiveBrokerIds);
            
            // Find removed (failed) brokers
            Set<Integer> removedBrokerIds = findRemovedBrokerIds(existingLiveBrokerIds, newLiveBrokerIds);
            
            // Notify controller of changes
            if (!addedBrokerIds.isEmpty()) {
                logger.info("New brokers joined: " + addedBrokerIds);
                controller.processNewlyAddedBrokers(addedBrokerIds);
            }
            
            if (!removedBrokerIds.isEmpty()) {
                logger.warning("Brokers failed/removed: " + removedBrokerIds);
                controller.processRemovedBrokers(removedBrokerIds);
            }
            
        } catch (Throwable e) {
            logger.severe("Error synchronizing broker list: " + e.getMessage());
            e.printStackTrace();
        }
    }

    /**
     * Finds brokers that have been newly added to the cluster.
     * 
     * @param currentBrokerIds The controller's current view of brokers
     * @param liveBrokerIds The actual live brokers from ZooKeeper
     * @return Set of newly added broker IDs
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * private Set<Integer> findNewlyAddedBrokerIds(Set<Integer> currentBrokerIds, Set<Integer> liveBrokerIds) {
     *     Set<Integer> newBrokerIds = new HashSet<>(liveBrokerIds);
     *     newBrokerIds.removeAll(currentBrokerIds);
     *     return newBrokerIds;
     * }
     */
    private Set<Integer> findNewlyAddedBrokerIds(Set<Integer> currentBrokerIds, Set<Integer> liveBrokerIds) {
        Set<Integer> newBrokerIds = new HashSet<>(liveBrokerIds);
        newBrokerIds.removeAll(currentBrokerIds);
        return newBrokerIds;
    }

    /**
     * Finds brokers that have been removed from the cluster (failed or shutdown).
     * 
     * @param currentBrokerIds The controller's current view of brokers
     * @param liveBrokerIds The actual live brokers from ZooKeeper
     * @return Set of removed broker IDs
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * private Set<Integer> findRemovedBrokerIds(Set<Integer> currentBrokerIds, Set<Integer> liveBrokerIds) {
     *     Set<Integer> removedBrokerIds = new HashSet<>(currentBrokerIds);
     *     removedBrokerIds.removeAll(liveBrokerIds);
     *     return removedBrokerIds;
     * }
     */
    private Set<Integer> findRemovedBrokerIds(Set<Integer> currentBrokerIds, Set<Integer> liveBrokerIds) {
        Set<Integer> removedBrokerIds = new HashSet<>(currentBrokerIds);
        removedBrokerIds.removeAll(liveBrokerIds);
        return removedBrokerIds;
    }
}

