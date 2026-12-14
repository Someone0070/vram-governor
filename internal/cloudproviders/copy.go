package cloudproviders

import "vram-governor/internal/domain"

// Keep the admission cache detached from caller-owned slices and pointers.
func cloneProvider(p domain.CloudProvider) domain.CloudProvider {
	p.Models = append([]domain.CloudModel(nil), p.Models...)
	for i := range p.Models {
		if p.Models[i].PriceAt != nil {
			at := *p.Models[i].PriceAt
			p.Models[i].PriceAt = &at
		}
	}
	p.Catalog = append([]domain.CloudCatalogModel(nil), p.Catalog...)
	for i := range p.Catalog {
		p.Catalog[i].Pricing = append([]byte(nil), p.Catalog[i].Pricing...)
		if p.Catalog[i].PriceAt != nil {
			at := *p.Catalog[i].PriceAt
			p.Catalog[i].PriceAt = &at
		}
	}
	p.KeyCiphertext = append([]byte(nil), p.KeyCiphertext...)
	p.KeyNonce = append([]byte(nil), p.KeyNonce...)
	if p.CatalogAt != nil {
		at := *p.CatalogAt
		p.CatalogAt = &at
	}
	if p.KeySetAt != nil {
		at := *p.KeySetAt
		p.KeySetAt = &at
	}
	return p
}
