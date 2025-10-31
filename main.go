package main

import (
	"flag"
	"log"
	"os"
	"time"

	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
)

func main() {
	var kubeConfig *string
	if home := homedir.HomeDir(); home != "" {
		kubeConfig = flag.String("kubeconfig", clientcmd.RecommendedHomeFile, "absolute path to the kubeConfig file")
	} else {
		kubeConfig = flag.String("kubeconfig", "", "absolute path to the kubeConfig file")
	}

	flag.Parse()
	log.Printf("kubeConfig=%s\n", *kubeConfig)
	config, err := GetKubeConfig(*kubeConfig)
	if err != nil {
		log.Fatalf("Error getting kube config file. %s", err.Error())
	}
	clientSet, err := kubernetes.NewForConfig(config)
	if err != nil {
		log.Fatalf("Error building kubernetes clientset. %s", err.Error())
	}

	stopCh := make(chan struct{})
	informerFactory := informers.NewSharedInformerFactory(clientSet, time.Minute*10)
	c := newController(clientSet, informerFactory.Core().V1().Secrets(), informerFactory.Core().V1().Namespaces())
	informerFactory.Start(stopCh)
	c.Run(stopCh)

}

// GetKubeConfig tries to get kube config to connect to k8s cluster. It first tries to read the file provided via commandline.
// If that is not successful, then tries to check if KUBECONFIG environment variable is set and even if that is unsuccessful
// it then assumes that the program is running within cluster and tries to build config with InClusterConfig()
func GetKubeConfig(kubeConfigPath string) (*rest.Config, error) {
	if _, err := os.Stat(kubeConfigPath); err != nil {
		kubeConfigPath, envExists := os.LookupEnv("KUBECONFIG")
		if !envExists || kubeConfigPath == "" {
			return rest.InClusterConfig()
		}
	}

	return clientcmd.BuildConfigFromFlags("", kubeConfigPath)
}
