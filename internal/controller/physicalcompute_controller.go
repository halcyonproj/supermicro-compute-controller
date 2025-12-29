/* Copyright 2024.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bougou/go-ipmi"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	halcyonv1alpha1 "github.com/halcyonproj/halcyon/api/v1alpha1"
)

// PhysicalComputeReconciler reconciles a PhysicalCompute object
type PhysicalComputeReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=halcyonproj.dev,resources=physicalcomputes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=halcyonproj.dev,resources=physicalinterfaces,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=halcyonproj.dev,resources=physicalcomputes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=halcyonproj.dev,resources=physicalinterfaces/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=halcyonproj.dev,resources=physicalcomputes/finalizers,verbs=update
// +kubebuilder:rbac:groups=halcyonproj.dev,resources=physicalinterfaces/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

func (r *PhysicalComputeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := log.FromContext(ctx)
	log.Info("Compute reconcile ran")

	// fetch the switch resource
	compute, err := r.GetCompute(ctx, req)
	if err != nil {
		log.Error(err, "Failed to get compute")
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// fetch the rack resource
	rack, err := r.GetRack(ctx, compute)
	if err != nil {
		log.Error(err, "Failed to get associated rack")
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// update the compute topology labels
	err = r.UpdateTopologyLabels(ctx, compute, rack)
	if err != nil {
		log.Error(err, "Failed to update topology labels")
	}

	username, password, err := r.GetBMCCredential(ctx, req, compute)
	if err != nil {
		log.Error(err, "Failed to get BMC credentials")

		// short circuit here as we will not be able to perform any of the below authenticated commands
		return ctrl.Result{RequeueAfter: time.Minute}, nil
	}

	// create the compute interfaces
	physicalInterfacesByName := make(map[string]*halcyonv1alpha1.PhysicalInterface)
	r.CreateOrUpdateInterfaces(ctx, username, password, compute, physicalInterfacesByName)

	// reconcile the status of the machine
	err = r.UpdateComputeStatus(ctx, username, password, compute, physicalInterfacesByName)
	if err != nil {
		log.Error(err, "Failed to update compute status")
	}

	return ctrl.Result{RequeueAfter: time.Minute}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *PhysicalComputeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	computeClassName := "supermicro"

	// Predicate to trigger reconciliation only on supermicro compute devices
	computePredicate := predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			newObj := e.ObjectNew.(*halcyonv1alpha1.PhysicalCompute)
			return newObj.Spec.ComputeClass == computeClassName
		},

		// Allow create events
		CreateFunc: func(e event.CreateEvent) bool {
			obj := e.Object.(*halcyonv1alpha1.PhysicalCompute)
			return obj.Spec.ComputeClass == computeClassName
		},

		// Allow delete events
		DeleteFunc: func(e event.DeleteEvent) bool {
			obj := e.Object.(*halcyonv1alpha1.PhysicalCompute)
			return obj.Spec.ComputeClass == computeClassName
		},

		// Allow generic events (e.g., external triggers)
		GenericFunc: func(e event.GenericEvent) bool {
			obj := e.Object.(*halcyonv1alpha1.PhysicalCompute)
			return obj.Spec.ComputeClass == computeClassName
		},
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&halcyonv1alpha1.PhysicalCompute{}).
		WithEventFilter(computePredicate).
		Complete(r)
}

// GetBMCCredential returns the username and password for the BMC
func (r *PhysicalComputeReconciler) GetBMCCredential(ctx context.Context, req ctrl.Request, compute *halcyonv1alpha1.PhysicalCompute) (username string, password string, err error) {
	cred := &corev1.Secret{}
	err = r.Get(ctx, types.NamespacedName{Namespace: req.NamespacedName.Namespace, Name: compute.Spec.BMC.Connection.CredentialRef.Name}, cred)
	if err != nil {
		return "", "", err
	}

	// parse username and password properties from CredentialRef Secret object
	username = string(cred.Data["username"])
	password = string(cred.Data["password"])
	return username, password, nil
}

// GetCompute returns the PhysicalCompute resource being reconciled
func (r *PhysicalComputeReconciler) GetCompute(ctx context.Context, req ctrl.Request) (*halcyonv1alpha1.PhysicalCompute, error) {
	compute := &halcyonv1alpha1.PhysicalCompute{}
	err := r.Get(ctx, req.NamespacedName, compute)
	return compute, err
}

// GetRack returns the Rack resource being reconciled
func (r *PhysicalComputeReconciler) GetRack(ctx context.Context, compute *halcyonv1alpha1.PhysicalCompute) (*halcyonv1alpha1.Rack, error) {
	rack := &halcyonv1alpha1.Rack{}
	err := r.Get(ctx, types.NamespacedName{Name: compute.Spec.Location.RackName, Namespace: compute.Namespace}, rack)
	return rack, err
}

// UpdateTopologyLabels updates the PhysicalCompute topology labels
func (r *PhysicalComputeReconciler) UpdateTopologyLabels(ctx context.Context, compute *halcyonv1alpha1.PhysicalCompute, rack *halcyonv1alpha1.Rack) error {
	var regionTopologyKey = "topology.halcyonproj.dev/region"
	var availabilityZoneTopologyKey = "topology.halcyonproj.dev/availability-zone"
	var datacenterTopologyKey = "topology.halcyonproj.dev/datacenter"
	var rackTopologyKey = "topology.halcyonproj.dev/rack"

	if compute.Labels == nil {
		compute.Labels = make(map[string]string)
	}

	compute.Labels[rackTopologyKey] = rack.Name
	compute.Labels[datacenterTopologyKey] = rack.Labels[datacenterTopologyKey]
	compute.Labels[availabilityZoneTopologyKey] = rack.Labels[availabilityZoneTopologyKey]
	compute.Labels[regionTopologyKey] = rack.Labels[regionTopologyKey]

	return r.Update(ctx, compute)
}

func (r *PhysicalComputeReconciler) CreateOrUpdateInterfaces(ctx context.Context, username string, password string, compute *halcyonv1alpha1.PhysicalCompute, physicalInterfacesByName map[string]*halcyonv1alpha1.PhysicalInterface) error {
	createOrUpdateInterface := func(iface halcyonv1alpha1.PhysicalComputeInterfaces) {
		sanitizedMAC := r.SanitizeMAC(iface.MAC)

		physicalInterface, err := r.GetInterface(ctx, sanitizedMAC, compute.Namespace)

		// TODO move above to GetInterface
		if err != nil && apierrors.IsNotFound(err) {
			r.CreateInterface(ctx, compute, sanitizedMAC, compute.Namespace)
			if err != nil {
				// TODO handle error
			}
		} else if err != nil {
			// TODO handle error
		}

		// TODO error handling
		err = r.UpdateInterfaceTopologyLabels(ctx, physicalInterface, compute)
		err = r.UpdateInterfaceStatus(ctx, physicalInterface, physicalInterfacesByName)

		// update interfaces map
		physicalInterfacesByName[iface.Name] = physicalInterface
	}

	for _, iface := range compute.Spec.Interfaces {
		createOrUpdateInterface(iface)
	}

	mgmtIface, ok := physicalInterfacesByName[compute.Spec.BMC.Connection.InterfaceName]
	if ok {
		discoveredInterfaces, err := r.DiscoverInterfaces(mgmtIface.Status.IPAddress, username, password)
		if err != nil {
			return errors.New("Could not find BMC interface to perform additional interface discovery")
		}

		for _, iface := range discoveredInterfaces {
			createOrUpdateInterface(iface)
		}
	}

	return nil
}

// GetInterface returns the PhysicalInterface resource being reconciled
func (r *PhysicalComputeReconciler) GetInterface(ctx context.Context, name string, namespace string) (*halcyonv1alpha1.PhysicalInterface, error) {
	port := &halcyonv1alpha1.PhysicalInterface{}
	err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, port)
	return port, err
}

func (r *PhysicalComputeReconciler) UpdateInterfaceTopologyLabels(ctx context.Context, physicalInterface *halcyonv1alpha1.PhysicalInterface, compute *halcyonv1alpha1.PhysicalCompute) error {
	var regionTopologyKey = "topology.halcyonproj.dev/region"
	var availabilityZoneTopologyKey = "topology.halcyonproj.dev/availability-zone"
	var datacenterTopologyKey = "topology.halcyonproj.dev/datacenter"
	var rackTopologyKey = "topology.halcyonproj.dev/rack"
	var computeTopologyKey = "topology.halcyonproj.dev/compute"

	if physicalInterface.Labels == nil {
		physicalInterface.Labels = make(map[string]string)
	}

	physicalInterface.Labels[computeTopologyKey] = compute.Name
	physicalInterface.Labels[rackTopologyKey] = compute.Labels[rackTopologyKey]
	physicalInterface.Labels[datacenterTopologyKey] = compute.Labels[datacenterTopologyKey]
	physicalInterface.Labels[availabilityZoneTopologyKey] = compute.Labels[availabilityZoneTopologyKey]
	physicalInterface.Labels[regionTopologyKey] = compute.Labels[regionTopologyKey]

	return r.Update(ctx, physicalInterface)
}

func (r *PhysicalComputeReconciler) CreateInterface(ctx context.Context, compute *halcyonv1alpha1.PhysicalCompute, name string, namespace string) error {
	// Define a new PhysicalInterface
	newPhysicalInterface := &halcyonv1alpha1.PhysicalInterface{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
	}

	controllerutil.SetControllerReference(compute, newPhysicalInterface, r.Scheme)

	return r.Create(ctx, newPhysicalInterface)
}

func (r *PhysicalComputeReconciler) UpdateInterfaceStatus(ctx context.Context, physicalInterface *halcyonv1alpha1.PhysicalInterface, physicalInterfacesByName map[string]*halcyonv1alpha1.PhysicalInterface) error {
	physicalInterface.Status.MACAddress = r.ParseMAC(physicalInterface.Name)
	return r.Status().Update(ctx, physicalInterface)
}

func (r *PhysicalComputeReconciler) SanitizeMAC(mac string) string {
	return strings.ToLower(strings.ReplaceAll(mac, ":", "-"))
}

func (r *PhysicalComputeReconciler) ParseMAC(mac string) string {
	return strings.ToLower(strings.ReplaceAll(mac, "-", ":"))
}

func (r *PhysicalComputeReconciler) UpdateComputeStatus(ctx context.Context, username string, password string, compute *halcyonv1alpha1.PhysicalCompute, physicalInterfacesByName map[string]*halcyonv1alpha1.PhysicalInterface) error {
	port := 623

	mgmtIface, ok := physicalInterfacesByName[compute.Spec.BMC.Connection.InterfaceName]

	if ok && mgmtIface.Status.IPAddress != "" {
		client, err := ipmi.NewClient(mgmtIface.Status.IPAddress, port, username, password)
		if err != nil {
			return err
		}

		err = client.Connect()
		if err != nil {
			return err
		}
		defer client.Close()
		err = r.UpdateComputePowerState(client, compute)
		if err != nil {
			// TODO log error
		}

		err = UpdateBIOSInfo(client, compute)
		if err != nil {
			// TODO log error
		}

		err = UpdateBMCInfo(client, compute)
		if err != nil {
			// TODO log error
		}

		err = UpdateDeviceInfo(client, compute)
		if err != nil {
			// TODO log error
		}

		err = UpdateGUID(client, compute)
		if err != nil {
			// TODO log error
		}

		err = UpdateBMCConditions(client, compute)
		if err != nil {
			// TODO log error
		}

		err = GetResources(compute)
		if err != nil {
			// TODO log error
		}

		// persist updates to the compute status
		return r.Status().Update(ctx, compute)
	} else {
		return errors.New("Could not communicated with BMC. Invalid or non-existent IP address on associated compute interface")
	}
}

func (r *PhysicalComputeReconciler) UpdateComputePowerState(client *ipmi.Client, compute *halcyonv1alpha1.PhysicalCompute) error {
	// default power state, power policy, UID light to 'unknown'
	compute.Status.BMC.PowerPolicy = "unknown"
	compute.Status.BMC.PowerState = "unknown"
	compute.Status.UID = "unknown"

	// update the status object with an accurate reflection of the current power state
	status, err := client.GetChassisStatus()
	if err != nil {
		return err
	}

	if status.PowerIsOn {
		compute.Status.BMC.PowerState = "on"
	} else {
		compute.Status.BMC.PowerState = "off"
	}

	if status.ChassisIdentifySupported {
		if status.ChassisIdentifyState == 0 {
			compute.Status.UID = "off"
		} else if status.ChassisIdentifyState == 1 || status.ChassisIdentifyState == 2 {
			compute.Status.UID = "on"
		}
	}

	compute.Status.BMC.PowerPolicy = status.PowerRestorePolicy.String()

	// reconcile the power state by powering the machine on or off
	if (compute.Spec.BMC.PowerState != "") && (compute.Status.BMC.PowerState != compute.Spec.BMC.PowerState) {
		var cmd ipmi.ChassisControl
		if compute.Spec.BMC.PowerState == "on" {
			cmd = 1
		} else if compute.Spec.BMC.PowerState == "off" {
			cmd = 0
		} else {
			// TODO don't short circuit function here, simply log the error
			return errors.New("Invalid PowerState provided")
		}

		// note: we purposefully do not immediately set the PowerState in the status object here and rather wait for the reconciliation
		// loop to update it on the next iteration if the machine was successfully powered on
		_, err := client.ChassisControl(cmd)
		if err != nil {
			// TODO don't short circuit function here, simply log the error
			return err
		}

		if compute.Spec.BMC.PowerState == "on" {
			r.Recorder.Eventf(compute, "Normal", "PowerOn", "Power turned on")
		} else if compute.Spec.BMC.PowerState == "off" {
			r.Recorder.Eventf(compute, "Normal", "PowerOff", "Power turned off")
		}
	}

	// reconcile the UID light state by turning it on or off
	if (compute.Spec.UID != "") && (compute.Status.UID != compute.Spec.UID) {
		var lightOn bool
		if compute.Spec.UID == "on" {
			lightOn = true
		} else if compute.Spec.UID == "off" {
			lightOn = false
		} else {
			// TODO don't short circuit function here, simply log the error
			return errors.New("Invalid UID state provided")
		}

		_, err := client.ChassisIdentify(0, lightOn)
		if err != nil {
			// TODO don't short circuit function here, simply log the error
			return err
		}

		// immediately set the state of the UID light if command succeeded so we don't need to wait for next reconciliation loop
		compute.Status.UID = compute.Spec.UID

		if compute.Status.UID == "on" {
			r.Recorder.Eventf(compute, "Normal", "UIDOn", "UID turned on")
		} else if compute.Status.UID == "off" {
			r.Recorder.Eventf(compute, "Normal", "UIDOff", "UID turned off")
		}
	}

	return nil
}

func UpdateBIOSInfo(client *ipmi.Client, compute *halcyonv1alpha1.PhysicalCompute) error {
	response, err := client.RawCommand(ipmi.NetFnOEMSupermicroRequest, 0xAC, []byte{0x00}, "Get BIOS Version")
	if err != nil {
		return err
	}

	compute.Status.BMC.BIOSVersion = strings.TrimSpace(string(response.Response))

	// remove special character at the end of the string
	compute.Status.BMC.BIOSVersion = compute.Status.BMC.BIOSVersion[:len(compute.Status.BMC.BIOSVersion)-1]

	response, err = client.RawCommand(ipmi.NetFnOEMSupermicroRequest, 0xAC, []byte{0x01}, "Get BIOS Build Date")
	if err != nil {
		return err
	}

	compute.Status.BMC.BIOSBuildDate = strings.TrimSpace(string(response.Response))

	// remove special character at the end of the string
	compute.Status.BMC.BIOSBuildDate = compute.Status.BMC.BIOSBuildDate[:len(compute.Status.BMC.BIOSBuildDate)-1]

	// Go reference format which should never change
	dateLayout := "01/02/2006"

	// format BIOS build date for RFC3339
	buildDate, err := time.Parse(dateLayout, compute.Status.BMC.BIOSBuildDate)
	compute.Status.BMC.BIOSBuildDate = buildDate.Format(time.RFC3339)

	return nil
}

func UpdateBMCInfo(client *ipmi.Client, compute *halcyonv1alpha1.PhysicalCompute) error {
	response, err := client.GetDeviceID()
	if err != nil {
		return err
	}

	compute.Status.BMC.IPMIVersion = strings.TrimSpace(fmt.Sprintf("%d.%d", response.MajorIPMIVersion, response.MinorIPMIVersion))
	compute.Status.BMC.FirmwareVersion = strings.TrimSpace(fmt.Sprintf("%d.%d", response.MajorFirmwareRevision, response.MinorFirmwareRevision))
	compute.Status.BMC.ManufacturerID = strings.TrimSpace(fmt.Sprintf("%d", response.ManufacturerID))
	compute.Status.BMC.ManufacturerName = ipmi.OEM(response.ManufacturerID).String()

	return nil
}

func UpdateDeviceInfo(client *ipmi.Client, compute *halcyonv1alpha1.PhysicalCompute) error {
	response, err := client.GetFRU(0, "Get device FRU info")
	if err != nil {
		return err
	}

	deviceInfo := halcyonv1alpha1.PhysicalComputeDeviceInfoStatus{}

	deviceInfo.Board.ManufacturerName = string(response.BoardInfoArea.Manufacturer)
	deviceInfo.Board.PartNumber = string(response.BoardInfoArea.PartNumber)
	deviceInfo.Board.Serial = string(response.BoardInfoArea.SerialNumber)

	deviceInfo.Chassis.PartNumber = string(response.ChassisInfoArea.PartNumber)
	deviceInfo.Chassis.Serial = string(response.ChassisInfoArea.SerialNumber)

	deviceInfo.Product.ManufacturerName = string(response.ProductInfoArea.Manufacturer)
	deviceInfo.Product.PartNumber = string(response.ProductInfoArea.PartModel)
	deviceInfo.Product.Serial = string(response.ProductInfoArea.SerialNumber)

	compute.Status.DeviceInfo = deviceInfo

	return nil
}

func UpdateGUID(client *ipmi.Client, compute *halcyonv1alpha1.PhysicalCompute) error {
	response, err := client.GetSystemGUID()
	guidMode := ipmi.GUIDModeRFC4122
	guid, err := ipmi.ParseGUID(response.GUID[:], guidMode)
	if err != nil {
		return err
	}

	compute.Status.BMC.GUID = guid.String()
	return nil
}

func GetCoolingFaultStatusCondition(status *ipmi.GetChassisStatusResponse) halcyonv1alpha1.PhysicalComputeConditionStatus {
	const conditionType = "CoolingFault"

	faultReason := "SystemHasNoCoolingFault"
	faultMessage := "no cooling fault detected on the system"
	faultStatus := false

	if status.CollingFanFault {
		faultReason = "FanFault"
		faultMessage = "fan fault detected on the system"
		faultStatus = true
	}

	return halcyonv1alpha1.PhysicalComputeConditionStatus{
		Type:    conditionType,
		Reason:  faultReason,
		Status:  strconv.FormatBool(faultStatus),
		Message: faultMessage,
	}
}

func GetStorageFaultStatusCondition(status *ipmi.GetChassisStatusResponse) halcyonv1alpha1.PhysicalComputeConditionStatus {
	const conditionType = "StorageFault"

	faultReason := "SystemHasNoStorageFault"
	faultMessage := "no storage fault detected on the system"
	faultStatus := false

	if status.DriveFault {
		faultReason = "DriveFault"
		faultMessage = "drive fault detected on the system"
		faultStatus = true
	}

	return halcyonv1alpha1.PhysicalComputeConditionStatus{
		Type:    conditionType,
		Reason:  faultReason,
		Status:  strconv.FormatBool(faultStatus),
		Message: faultMessage,
	}
}

func GetPhysicalDisruptionStatusCondition(status *ipmi.GetChassisStatusResponse) halcyonv1alpha1.PhysicalComputeConditionStatus {
	const conditionType = "PhysicalDisruption"

	disruptionReason := "SystemHasNoPhysicalDisruption"
	disruptionMessage := "no physical disruption detected on the system"
	disruptionStatus := false

	if status.ChassisIntrusionActive {
		disruptionReason = "ChassisIntrusion"
		disruptionMessage = "chassis intrusion detected on the system"
		disruptionStatus = true
	}

	return halcyonv1alpha1.PhysicalComputeConditionStatus{
		Type:    conditionType,
		Reason:  disruptionReason,
		Status:  strconv.FormatBool(disruptionStatus),
		Message: disruptionMessage,
	}
}

func GetPowerFaultStatusCondition(status *ipmi.GetChassisStatusResponse) halcyonv1alpha1.PhysicalComputeConditionStatus {
	const conditionType = "PowerFault"

	faultReason := "SystemHasNoPowerFault"
	faultMessage := "no power fault detected on the system"
	faultStatus := false

	if status.PowerFault {
		faultReason = "MainPowerFault"
		faultMessage = "main power fault detected on the system"
		faultStatus = true
	} else if status.PowerOverload {
		faultReason = "PowerOverload"
		faultMessage = "power overload detected on the system"
		faultStatus = true
	} else if status.PowerControlFault {
		faultReason = "PowerControlFault"
		faultMessage = "power control fault detected on the system"
		faultStatus = true
	}

	return halcyonv1alpha1.PhysicalComputeConditionStatus{
		Type:    conditionType,
		Reason:  faultReason,
		Status:  strconv.FormatBool(faultStatus),
		Message: faultMessage,
	}
}

func UpdateBMCConditions(client *ipmi.Client, compute *halcyonv1alpha1.PhysicalCompute) error {
	response, err := client.GetChassisStatus()
	if err != nil {
		return err
	}

	currentConditions := make(map[string]halcyonv1alpha1.PhysicalComputeConditionStatus)
	updatedConditions := []halcyonv1alpha1.PhysicalComputeConditionStatus{}
	previousConditions := compute.Status.Conditions

	// fetch all current conditions
	currentConditions["PowerFault"] = GetPowerFaultStatusCondition(response)
	currentConditions["StorageFault"] = GetStorageFaultStatusCondition(response)
	currentConditions["CoolingFault"] = GetCoolingFaultStatusCondition(response)
	currentConditions["PhysicalDisruption"] = GetPhysicalDisruptionStatusCondition(response)

	for _, condition := range previousConditions {
		matchedCondition, ok := currentConditions[condition.Type]
		if ok {
			if matchedCondition.Reason != condition.Reason || condition.LastTransitionTime == "" {
				matchedCondition.LastTransitionTime = time.Now().Format(time.RFC3339)
			} else {
				matchedCondition.LastTransitionTime = condition.LastTransitionTime
			}

			updatedConditions = append(updatedConditions, matchedCondition)
			delete(currentConditions, condition.Type)
		}
	}

	for _, condition := range currentConditions {
		condition.LastTransitionTime = time.Now().Format(time.RFC3339)
		updatedConditions = append(updatedConditions, condition)
	}

	compute.Status.Conditions = updatedConditions

	return nil
}

func SliceToMAC(slice []string) string {
	return strings.Join(slice, ":")
}

func ConvertRawIPMIResponseToHexStrings(response []byte) []string {
	hexStrings := make([]string, len(response))

	for i, b := range response {
		hexStrings[i] = fmt.Sprintf("%02X", b)
	}

	return hexStrings
}

func GetFirstInterfaceMAC(client *ipmi.Client) (string, error) {
	response, err := client.RawCommand(ipmi.NetFnOEMSupermicroRequest, 0x21, nil, "Get first interface MAC address")
	if err != nil {
		return "", err
	}

	parsedResponse := ConvertRawIPMIResponseToHexStrings(response.Response)

	return SliceToMAC(parsedResponse[4:]), nil
}

func GetAdditionalInterfaceMACs(client *ipmi.Client) ([]string, error) {
	response, err := client.RawCommand(ipmi.NetFnOEMSupermicroRequest, 0x9F, nil, "Get additional interface MAC addresses")
	if err != nil {
		return nil, err
	}

	parsedResponse := ConvertRawIPMIResponseToHexStrings(response.Response)

	var additionalMACs []string

	numRemainingMACs, err := strconv.Atoi(parsedResponse[0])
	if err != nil {
		return additionalMACs, err
	}

	startIndex := 1
	endIndex := 7
	i := 1
	for i <= numRemainingMACs {
		additionalMACs = append(additionalMACs, SliceToMAC(parsedResponse[startIndex:endIndex]))
		startIndex += 6
		endIndex += 6
		i++
	}

	return additionalMACs, nil
}

func (r *PhysicalComputeReconciler) DiscoverInterfaces(host string, username string, password string) ([]halcyonv1alpha1.PhysicalComputeInterfaces, error) {
	// TODO move magic Supermicro MAC discovery below out to own compute provider
	var discoveredMACs []string
	var discoveredInterfaces []halcyonv1alpha1.PhysicalComputeInterfaces
	port := 623

	client, err := ipmi.NewClient(host, port, username, password)
	if err != nil {
		return discoveredInterfaces, err
	}

	err = client.Connect()
	if err != nil {
		return discoveredInterfaces, err
	}
	defer client.Close()

	firstMACAddress, err := GetFirstInterfaceMAC(client)
	discoveredMACs = append(discoveredMACs, firstMACAddress)

	additionalMACAddresses, err := GetAdditionalInterfaceMACs(client)
	discoveredMACs = slices.Concat(discoveredMACs, additionalMACAddresses)

	for i, macAddress := range discoveredMACs {
		iface := halcyonv1alpha1.PhysicalComputeInterfaces{}
		iface.Name = fmt.Sprintf("%s%d", "eth", i)
		iface.MAC = macAddress
		discoveredInterfaces = append(discoveredInterfaces, iface)
	}

	return discoveredInterfaces, nil
}

func GetResources(compute *halcyonv1alpha1.PhysicalCompute) error {
	return nil
}
