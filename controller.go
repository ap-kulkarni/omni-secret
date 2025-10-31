package main

import (
	"context"
	"errors"
	"log"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/wait"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	coreListers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

type controller struct {
	clientset         kubernetes.Interface
	secretLister      coreListers.SecretLister
	secretCacheSynced cache.InformerSynced
	queue             workqueue.RateLimitingInterface
	nsCacheSynced     cache.InformerSynced
	nsLister          coreListers.NamespaceLister
}

func newController(clientset kubernetes.Interface, secretInformer coreinformers.SecretInformer, nsInformer coreinformers.NamespaceInformer) *controller {
	c := &controller{
		clientset:         clientset,
		secretLister:      secretInformer.Lister(),
		secretCacheSynced: secretInformer.Informer().HasSynced,
		nsLister:          nsInformer.Lister(),
		nsCacheSynced:     nsInformer.Informer().HasSynced,
		queue:             workqueue.NewNamedRateLimitingQueue(workqueue.DefaultControllerRateLimiter(), "omni-secret"),
	}

	_, err := secretInformer.Informer().AddEventHandler(
		cache.ResourceEventHandlerFuncs{
			AddFunc:    c.handleAdd,
			DeleteFunc: c.handleDel,
		},
	)
	if err != nil {
		log.Fatal("Error creating omni-secret controller:", err)
	}

	return c
}

func (c *controller) Run(stopCh <-chan struct{}) {
	log.Println("Starting omni-secret controller")
	if !cache.WaitForCacheSync(stopCh, c.secretCacheSynced, c.nsCacheSynced) {
		log.Println("waiting for secret and ns caches to be synced")
	}

	go wait.Until(c.worker, time.Second, stopCh)

	<-stopCh
}

func (c *controller) worker() {
	for c.processItem() {

	}
}

func (c *controller) processItem() bool {
	item, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	defer c.queue.Forget(item)

	name, namespace, err := getNameAndNamespaceFromItem(item)
	if err != nil {
		return false
	}
	if namespace == metav1.NamespaceSystem {
		log.Printf("Skipping secret %s because it is a system namespace", name)
		return true
	}
	log.Printf("Processing secret %s for namespace %s", name, namespace)
	obj, err := meta.Accessor(item)
	if err != nil {
		log.Printf("cannot cast cache item for %s to v1 object", name)
		return false
	}
	objLabels := obj.GetLabels()
	if _, ok := objLabels["omni-secret"]; !ok {
		log.Printf("Skipping secret %s because it does not have the omni-secret label", name)
		return true
	}

	// Check if secret is deleted from the namespace
	_, err = c.clientset.CoreV1().Secrets(namespace).Get(context.Background(), name, metav1.GetOptions{})
	if apiErrors.IsNotFound(err) {
		err := c.deleteOmniSecret(name, namespace)
		if err != nil {
			log.Printf("There were errors while deleting secret %s from all namespaces", name)
			return false
		}
		return true
	}
	err = c.syncSecret(name, namespace)
	if err != nil {
		log.Printf("There were errors while syncing secret %s from all namespaces", name)
		return false
	}
	return true
}

func (c *controller) handleAdd(obj interface{}) {
	c.queue.Add(obj)
}

func (c *controller) handleDel(obj interface{}) {
	c.queue.Add(obj)
}

func (c *controller) secretExists(name, namespace string) bool {
	_, err := c.secretLister.Secrets(namespace).Get(name)
	if err != nil {
		return false
	}
	return true
}

func (c *controller) deleteOmniSecret(name, originalNamespace string) error {
	namespaces, err := c.nsLister.List(labels.Everything())
	if err != nil {
		log.Printf("Error listing namespaces: %v", err)
		return err
	}
	deleteError := false
	for _, namespaceObj := range namespaces {
		namespace := namespaceObj.GetName()
		if namespaceNotEligibleForProcessing(namespace, originalNamespace) {
			continue
		}
		// Delete logic from below can trigger more delete events causing this function getting called multiple times
		// for same secret. Hence, we check if secret is already deleted and continue if that's the case.
		if !c.secretExists(name, namespace) {
			continue
		}
		err := c.clientset.CoreV1().Secrets(namespace).Delete(context.Background(), name, metav1.DeleteOptions{})
		if err != nil {
			log.Printf("Error deleting secret %s from namespace: %s. %v", name, namespace, err)
			deleteError = true
		}
	}
	if deleteError {
		return errors.New("")
	}
	return nil
}

func (c *controller) syncSecret(name, originalNamespace string) error {
	secret, err := c.secretLister.Secrets(originalNamespace).Get(name)
	if err != nil {
		log.Printf("Error getting secret %s from lister: %v", name, err)
		return err
	}
	namespaces, err := c.nsLister.List(labels.Everything())
	if err != nil {
		log.Printf("Error listing namespaces: %v", err)
		return err
	}
	syncError := false
	for _, namespace := range namespaces {
		nsName := namespace.GetName()
		if namespaceNotEligibleForProcessing(nsName, originalNamespace) {
			continue
		}
		// Create logic below will trigger more events, causing this function to be called multiple times for same
		// secret. Hence, we first check if secret already exists and continue if that's the case
		if c.secretExists(name, nsName) {
			continue
		}
		omniSecret := corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: nsName,
				Labels:    secret.GetLabels(),
			},
			Data:       secret.Data,
			Type:       secret.Type,
			StringData: secret.StringData,
		}
		_, err := c.clientset.CoreV1().Secrets(nsName).Create(context.Background(), &omniSecret, metav1.CreateOptions{})
		if err != nil {
			log.Printf("Error creating secret %s in namespace %s. Error: %v", name, nsName, err)
			syncError = true
		}

	}
	if syncError {
		return errors.New("")
	}
	return nil
}

func namespaceNotEligibleForProcessing(namespace string, originalNamespace string) bool {
	return namespace == originalNamespace || namespace == metav1.NamespaceSystem
}

func getNameAndNamespaceFromItem(item any) (string, string, error) {
	key, err := cache.MetaNamespaceKeyFunc(item)
	if err != nil {
		log.Printf("Error getting key for %v: %v", item, err)
		return "", "", err
	}
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		log.Printf("Error splitting key and namespace for %v: %v", key, err)
		return "", "", err
	}
	return name, namespace, nil
}
